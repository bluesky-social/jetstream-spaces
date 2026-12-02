# TypeScript client specification (`@bsky/jetstream-spaces`)

This document specifies `@bsky/jetstream-spaces`, a Node.js-only TypeScript package that backend apps use to work with a jetstream-spaces daemon.

The package contains two independent clients:

- **`JetstreamSpacesController`** holds the daemon's `/app` control connection. The daemon asks over it for the app's catalogue of managed spaces and for fresh authorization to read each space; the controller answers with the app's OAuth client. The app sends new-space hints over it.
- **`JetstreamSpacesStream`** reads what the daemon synced: its private event stream and archive (`network.bsky.jetstream.spaces.*`), with typed and validated records, an indexer, and a cursor-tracking runner.

An app runs exactly one controller per daemon (the daemon refuses a second control connection) and any number of stream consumers, in any process.

Out of scope: browsers (see [Platform](#platform)); the daemon's status endpoint (`network.bsky.jetstream.spaces.getStatus`); the app's own policy (which spaces to manage, who may read them, viewer authorization, visibility fences and recovery projections from the app guide §8-9).

## References

- **Daemon** (wire contract and behavior): `bluesky-social/jetstream-spaces`. Paths in this document are relative to that tree. The control protocol is `docs/APP_WEBSOCKET_PROTOCOL.md`; app obligations are in `docs/JETSTREAM_SPACES_APP_GUIDE.md`.
- **API model for the stream client**: Inspired by `@bsky/jetstream` (repo: `bluesky-social/bsky`, folder: `packages/jetstream`). `@bsky/jetstream-spaces` must not depend on it though. Its behaviors are restated below wherever they matter. there is no `mode: "spaces"` in that package, and repository docs that suggest one are wrong (issue #14).
- **atproto packages** (branch `permissioned-data` of `bluesky-social/atproto`): `@atproto/lex-schema`, `lex-data`, `lex-json`, `lex-cbor`, `lex-client`, `lex-space`, `space`, `syntax`, `ws-client`, and `oauth-client` (peer).

## Design decisions

| Topic                                      | Decision                                                                                                                                                                                                                                                                                                                         | Rationale                                                                                                                          |
| ------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| Control socket lifecycle                   | Explicit and dedicated: `JetstreamSpacesController.start()` owns the socket and nothing else.                                                                                                                                                                                                                                    | One connection per daemon; the app decides which process holds it.                                                                 |
| Grant IDs                                  | Derived by the library from the OAuth session; never in the package's public API.                                                                                                                                                                                                                                                | The daemon only uses them to skip a grant on retry.                                                                                |
| Policy guard, lock, recheck before writing | None. **Departs from** `APP_WEBSOCKET_PROTOCOL.md:138` and app guide §5, which require a recheck under the app's policy guard until the write completes.                                                                                                                                                                         | A credential issued during a sign-out race fails at its next refresh; `notifySignedOut(did)` drops in-flight work. Owner decision. |
| Local scope check                          | None.                                                                                                                                                                                                                                                                                                                            | The PDS refuses a delegation the session's scope does not cover.                                                                   |
| Callback errors                            | `getCatalog`/`getReaders` must not throw; if they do, `onError`, which rethrows by default (the process exits).                                                                                                                                                                                                                  | They are app bugs.                                                                                                                 |
| Trust                                      | The daemon is a trusted internal service: nothing it sends is validated beyond what decoding needs; message sizes are not asserted. Data the app supplies (catalogue, readers, authorization) and records (authored by arbitrary atproto users) are validated.                                                                   | Owner decision.                                                                                                                    |
| Event stream                               | In this package, live and archive replay, with `@bsky/jetstream`'s API shape.                                                                                                                                                                                                                                                    | Owner decision.                                                                                                                    |
| Event kinds                                | `commit`, `sync`, `scope`, `account`. No `identity`: the daemon produces none.                                                                                                                                                                                                                                                   | `jetstream/archive/sink.go:251` is the only producer path; no `KindIdentity` producer exists.                                      |
| Cursor                                     | `@bsky/jetstream`'s `CursorStore` (a number). A replaced archive is detected by sequence regression. **Departs from** app guide §11, which binds the cursor to `getStatus.archiveId`.                                                                                                                                            | Keeps the established shape; exact detection is a follow-up.                                                                       |
| Compression                                | Dict available at `network.bsky.jetstream.spaces.getZstdDictionary` (loaded when websocket is being setup, with a re-fetch on reconnect (in case the backend updates the dict)). Enabled on the `subscribeEvents` websocket by default (`compress: false` options out). Archive segment blocks are zstd frames, decoded on Node. |                                                                                                                                    |
| Platform                                   | Node.js 22.19 or newer only. Node built-ins (`node:zlib`, `node:crypto`) are used directly; there is no browser or other-runtime build.                                                                                                                                                                                          | Upgrade headers; zstd with dictionaries; the archive must never reach browsers.                                                    |

## Package

- **Name and module**: `@bsky/jetstream-spaces`, ESM only (`"type": "module"`), one entry point (`exports["."]` → `dist/index.js`), `sideEffects: false`, `engines.node >= 22.19.0`.
- **Runtime**: Node.js 22.19 or newer, only. The code imports Node built-ins where it needs them:
  - `node:zlib`: `zstdDecompressSync(frame, { maxOutputLength })` for archive blocks (added in Node 22.15.0 and 23.8.0), and with `{ dictionary }` for compressed live frames (dictionaries since Node 22.19.0 and 24.6.0, nodejs/node#59240); still experimental;
  - `node:crypto`: synchronous SHA-256 (`createHash`) for archive record CIDs.

  Web-standard globals that Node provides (`fetch`, `crypto.subtle`, `crypto.randomUUID`, `TextEncoder`, `AbortSignal`, `DOMException`) are used as such.

- **Build**: `tsconfig.build.json` (`types: ["node"]`) compiles `src` except the generated `src/lexicons`, which is a referenced project of its own, `tsconfig.lexicons.json` (writing `dist/lexicons`). Both write their `.tsbuildinfo` into `dist` (excluded from the package with `"!dist/*.tsbuildinfo"`). Tests use `tsconfig.tests.json` (`noEmit`), which references the lexicons project too.
- **Strictness** (`tsconfig.base.json`, on top of atproto's base config; the generated `src/lexicons` alone is compiled without `exactOptionalPropertyTypes`, see **XRPC over HTTP**): `strict`, `exactOptionalPropertyTypes`, `noUncheckedIndexedAccess`, `noUncheckedSideEffectImports`, `noImplicitReturns`, `noPropertyAccessFromIndexSignature`, `noImplicitOverride`, `noUnusedLocals`, `noUnusedParameters`, `noFallthroughCasesInSwitch`, `allowUnusedLabels: false`, `allowUnreachableCode: false`, `isolatedModules`, `verbatimModuleSyntax`, `erasableSyntaxOnly` (no enums, no parameter properties), `useDefineForClassFields`; `module: Node20`, `moduleResolution: node16`, `target: ES2023`, `composite`, declarations and source maps. Built with TypeScript 6 (`@typescript/typescript6`, `tsc6`).
- **Dependencies**: `@atproto/lex-cbor`, `lex-client`, `lex-data`, `lex-json`, `lex-schema`, `lex-space`, `space`, `syntax`, and `ws-client`. Peer: `@atproto/oauth-client >= 0.8.5`. Dev: `@atproto/lex`, for code generation only.
- **atproto tooling**: atproto data and requests go through the `@atproto/lex-*` packages, never hand-rolled code:
  - **XRPC over HTTP** is made with `xrpc()` from `@atproto/lex-client`, on an agent built from the service URL and the caller's `fetch` (`AgentConfig.fetch`), with the daemon's methods described by lex-schema definitions **generated** with `@atproto/lex` from the repository's lexicon documents, as atproto's packages do: a `lexicons.json` manifest (checked in) lists the methods and resolves them from `lexicons/network/bsky/jetstream/spaces/*.json` and, for the public definitions they reference, `jetstream/lexicons/` (directory resolvers, locked by CID); `lex install` symlinks the documents into the package's `lexicons/` and `lex build --clear --indexFile --lib @atproto/lex-schema` writes `src/lexicons/`, both git-ignored. The build runs `lex install --ci` then `lex build` first (`prebuild`), failing when a document drifted from the manifest. The generator types an optional property as `p?: T` while `l.optional()` infers `T | undefined`, which `exactOptionalPropertyTypes` rejects, so `src/lexicons` is its own TypeScript project with that flag off; hand-written code sees it through its declarations. This covers `planSnapshot`, `getBlock` and `getZstdDictionary`, and `com.atproto.space.getDelegationToken` through `@atproto/lex-space`'s `delegationTokenProviderFor`. Responses from the trusted daemon are not validated (`validateResponse: false`). Failures are lex-client's `XrpcFailure`s (`XrpcResponseError`, `XrpcFetchError`, `XrpcInvalidResponseError`), and their `shouldRetry()` decides what is retried.
  - **One exception**, `getSegment`: `xrpc()` buffers binary responses whole (`@atproto/lex-rpc` `response.ts:309-365`, re-exported by lex-client), while segments are 256 MiB by default (`jetstream/internal/ingest/config.go:31`) and a broken download resumes with `Range` (§2.4, §5.3). It is fetched with the agent's `fetch` and streamed; its URL (`nsid`, `parameters.toURLSearchParams`) comes from the generated `getSegment` schema, and its failures are reported as lex-client's (`XrpcFetchError`, `XrpcResponse.fromFetchResponse`). **NOTE**: switch it to `xrpc()` if and when `xrpc()` supports streaming responses.
  - **Data**: `@atproto/lex-json` (`jsonToLex`) and `@atproto/lex-cbor` (`decode`) convert records; `@atproto/lex-data` provides `Cid`s, CID construction and base64; `@atproto/lex-schema` defines and validates spaces and records; `@atproto/syntax` parses identifiers (`SpaceRef`, DIDs, NSIDs).
  - **WebSockets** (the control connection and the live stream) use `@atproto/ws-client`.
- **API surface**: the public APIs below (Part 1, and Part 2 section 11) are the minimum an implementation offers, not a limit. It may add public or static methods and export more types where that keeps the code simple: e.g. the runner's batch streams as stream methods, or a static method that starts a controller over a substitute provider. Code shared across classes goes through such methods, not through module-level hooks into private members (a `static {}` block assigning to a module variable), and generators are not private methods (`async *#name`).

The `@atproto/ws-client` features both clients rely on: `websocket(url, options)` as an async iterable of messages across reconnects, with `dataMode` (`'text'` or `'binary'`; a frame of the other kind fails with `DataModeError`), an async URL function awaited before each dial (`() => Awaitable<string>`), `headers`, `protocols`, `signal`, `onConnect(sender)`/`onDisconnect()` bracketing each connection, `beforeReconnect()` (awaited, alongside the backoff, before each redial), `handshakeTimeoutMs`, `maxReconnectSeconds`, `stableConnectionMs`, `heartbeat: { intervalMs, timeoutMs }`, `highWaterMark`, `lookup` (Node), `shouldReconnect(error)`, `onReconnect(error, { attempt })`; a `Sender` with `send(message): Promise<void>` (resolves once flushed on Node), `close(code, reason?)` (ends that connection only; 1006 drops it without a closing handshake) and `protocol`; the error classes `HandshakeRejectedError` (`.status`), `HandshakeTimeoutError`, `HeartbeatTimeoutError`, `CloseError`, `SocketError`, `IdleTimeoutError`, `BufferOverflowError`, `DataModeError`, `MessageTooBigError`; `CloseCode`. Its reconnect delay is `min(1000 × (2^attempt + U(−0.5, 0.5)), maxReconnectSeconds × 1000)` ms, with `attempt` counting failures since the last connection that stayed open `stableConnectionMs`.

## Part 1: `JetstreamSpacesController`

### Public API

```ts
export class JetstreamSpacesController implements AsyncDisposable {
  private constructor()

  /** Resolves once the first control connection is established. */
  static start(
    options: JetstreamSpacesController.Options
  ): Promise<JetstreamSpacesController>

  /** Whether a control connection is currently up (e.g. for a health check). */
  readonly connected: boolean

  /** The app committed a new space to its catalogue: ask the daemon to pick it up now. */
  notifySpaceAvailable(
    space: SpaceRef | string,
    options?: { signal?: AbortSignal }
  ): Promise<void>

  /** The user signed out: drop their in-flight authorizations before anything is sent. */
  notifySignedOut(did: DidString): void

  /** Stops reconnecting, closes the socket, cancels in-flight work and waits for it. */
  close(): Promise<void>
  [Symbol.asyncDispose](): Promise<void> // = close()
}

export declare namespace JetstreamSpacesController {
  interface Options {
    /** The daemon's private root (`--addr`), e.g. `http://127.0.0.1:3002`. */
    service: string
    /** Shared with the daemon's `--broker-token-file` (trimmed contents). */
    brokerSecret: string
    /** The app's OAuth client: sessions are restored from it by DID. */
    oauthClient: OAuthClient
    /** Every space the app wants the daemon to sync. Called once per catalogue traversal. */
    getCatalog(ctx: {
      signal: AbortSignal
    }): Awaitable<
      Iterable<SpaceRef | string> | AsyncIterable<SpaceRef | string>
    >
    /**
     * DIDs of users whose sessions may read `space`, best candidates first.
     * `undefined` means the app does not manage `space`.
     */
    getReaders(
      space: SpaceRef,
      ctx: { signal: AbortSignal }
    ): Awaitable<Iterable<DidString> | AsyncIterable<DidString> | undefined>
    /** Default `(error) => { throw error }`: the throw surfaces as an unhandled rejection. */
    onError?: (error: Error) => void
    /** A reader was passed over (e.g. to drop a stale reader hint). */
    onReaderError?: (error: ReaderError) => void
    /** Default: from the OAuth client's keys when it authenticates with `private_key_jwt`. */
    clientAttestation?: ClientAttestationProvider | false
    /** At most, and by default, the protocol's 12s. */
    requestTimeoutMs?: number
    /** Default `websocketTransport()`; pass `websocketTransport(options)` to tune the connection, or a custom transport for tests. */
    transport?: AppTransport
    /** Consecutive failed dials after which `start()` gives up. Default 10. */
    maxStartAttempts?: number
    /** Aborting it is `close()`. */
    signal?: AbortSignal
  }
}

class ReaderError extends JetstreamSpacesError {
  // error: 'NoEligibleGrant' | 'Unavailable'
  readonly did: DidString
  readonly space: SpaceRef
}

class JetstreamSpacesError extends LexError<ErrorCode> {} // message = the code; `cause` carries local detail, never sent
```

Usage:

```ts
const emitter = new EventEmitter()

const oauthClient = new OAuthClient({
  // ...
  onSessionDeleted: (did) => emitter.emit('sessionDeleted', did)
})

await using controller = await JetstreamSpacesController.start({
  service: 'http://127.0.0.1:3002',
  brokerSecret: await readFile('/run/secrets/jetstream-spaces-broker', 'utf8').then(
    (s) => s.trim()
  ),
  // Used internally to mint client attestations, and delegation tokens
  // @NOTE An improvement to the OAuthClient would be to emit events for session changes, so the controller can automatically react to them (without needing the external EventEmitter)
  oauthClient,
  getCatalog: () => db.listSyncedSpaces(),
  getReaders: (space) => db.listSpaceReaderDids(space),
  signal: shutdown.signal
})

// After committing a new space:
await controller.notifySpaceAvailable(space)

// When a user session is deleted
emitter.on('sessionDeleted', (did) => {
  controller.notifySignedOut(did)
})

// Whenever a new user session is established:
declare const oauthSession: OAuthSession
const client = new Client(oauthSession) // @atproto/lex-client
const { spaces } = await client.call(listSpaces) // @atproto/lex-space

db.addSpaces(oauthSession.did, spaces)
```

### Options

- **`service`**: the daemon's private root (its `--addr`), checked on its exact spelling against `^(https?)://(\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9._-]+)(?::([0-9]*))?/?$` (case-insensitive): no credentials, path, query, fragment or surrounding whitespace; a port, if present, in 1-65535 (an empty port is rejected). As in the Go client (`internal/appwire/client.go:20`), the host is not restricted: a DNS name, a dotted-decimal IPv4 address, or a bracketed IPv6 address without a zone. A numeric host that the WHATWG URL parser would read as a different address (`127.1`, octal `010.0.0.2`, hex `0x7f.1`) or refuse (`sync.123`) is rejected, since Go hands such a name, as spelled, to its resolver. The daemon's private listener belongs on loopback or an internal network (`docs/APP_WEBSOCKET_PROTOCOL.md`). The control URL is `ws://` (for `http`) or `wss://` (for `https`), the host, the port if given, and the path `/app`. Violations reject `start()` with a `TypeError`.
- **`brokerSecret`**: the trimmed contents of the daemon's `--broker-token-file`, matching `^[\x21-\x7e]+$` (nonempty, visible ASCII, bytes 33-126). It is not trimmed for the caller: a stray newline is an error. Sent as `Authorization: Bearer <secret>`; never logged, never in an error message, never enumerable on the controller.
- **`oauthClient`**: sessions are restored from it by DID.
- **`getCatalog({ signal })`**: every space the app wants synced, from one consistent read; called once per catalogue traversal. Must not throw.
- **`getReaders(space, { signal })`**: the DIDs of users whose sessions may read `space`, best candidates first (e.g. its owner, then users recently observed reading it; the app guide §5 recommends a per-space index and rotation, never scanning every session). `undefined` when the app does not manage `space`, including a space withdrawn from the catalogue whose withdrawal the daemon has not applied yet (protocol doc `:164`). Must not throw.
- **`onError`**: errors the app must act on. Called with: an error thrown by a callback; an invalid or duplicated catalogue entry; a reader that is not a DID; a handler that returned without answering; a refusal that would recur on a reconnect after `start()` (which stops the controller). When it throws, the throw is re-raised asynchronously as an unhandled rejection. Not called for transport trouble (failed writes, stalls, reconnects).
- **`onReaderError`**: a reader was passed over, as a `ReaderError`. An error it throws is treated as a callback error.
- **`clientAttestation`**: by default, when `oauthClient.clientMetadata.token_endpoint_auth_method === 'private_key_jwt'`, `clientAttestationProviderForOAuthClient(oauthClient)` from `@atproto/lex-space` (which throws, rejecting `start()`, when the client has no keyset), otherwise none; `false` disables; a function replaces it.
- **`requestTimeoutMs`**: the local deadline for every request in both directions, including its write; a `RangeError` outside (0, 12000].
- **`maxStartAttempts`**: how many consecutive dials may fail before the first connection is established; then `start()` rejects (see [Lifecycle](#lifecycle)). Default 10; a `RangeError` unless a positive integer. It does not apply after `start()`.

### Lifecycle

1. `start()` validates the options (synchronous failures reject the returned promise), creates the authorizer, then dials. It resolves when the first connection is established (upgrade accepted and the subprotocol selected), retrying transient failures until then with the reconnect policy below. It rejects with the error when a refusal would recur, with the last dial's error once `maxStartAttempts` consecutive dials have failed (e.g. the daemon is down), and with `signal.reason` when `signal` aborts first.
2. After `start()`, the controller reconnects until closed. A recurring refusal on a later dial ends it: `connected` becomes false, no further dial happens, and the error goes to `onError`.
3. `close()`, disposal and aborting `signal` stop reconnecting, close the socket normally (1000), fail pending outgoing calls with `JetstreamSpacesError('Unavailable')`, abort the signal of every in-flight callback, and resolve once those callbacks have returned. `close()` is idempotent and never rejects.

### Connection

- **Upgrade**: `GET /app` with `Authorization: Bearer <secret>`, `Sec-WebSocket-Protocol: jetstreamspaces.app.v1`, and no `Origin`. The connection is refused unless the server selects that subprotocol.
- **Transport**: `websocketTransport(options)` wraps `@atproto/ws-client`'s `websocket()`. Its defaults (each overridable, except the connection-scoped `signal`, `dataMode`, `headers`, `protocols`, `onConnect`, `onDisconnect` and `beforeReconnect`; `idleTimeoutMs` is not offered because the control channel is legitimately silent between requests):
  - `handshakeTimeoutMs: 12000` (a dial that has not upgraded by then is abandoned and retried);
  - `maxReconnectSeconds: 5` and `stableConnectionMs: 20000` (the backoff restarts only after a connection that lived 20s);
  - `heartbeat: { intervalMs: 20000, timeoutMs: 10000 }` (WebSocket ping frames; a missing pong replaces the connection);
  - `highWaterMark: 8 MiB` (two bytes per UTF-16 code unit: a maximal 4 MiB message must not pause the socket on its own, since a paused socket stops answering pings);
  - `lookup`: the local-only `dns.lookup` wrapper unless given (so `localhost` must resolve to local addresses only);
  - `shouldReconnect: jetstreamSpacesShouldReconnect`.
- **Reconnect policy** (`jetstreamSpacesShouldReconnect`): a `HandshakeRejectedError` with status 400, 401, 403 or 404 is permanent; any other status (notably 409, another app connection still active, and 503) is retried. `CloseError` (including 1000 when the daemon restarts), `SocketError`, `HandshakeTimeoutError`, `HeartbeatTimeoutError`, `IdleTimeoutError`, `BufferOverflowError`, `DataModeError` and `MessageTooBigError` are retried. Anything else is fatal.
- **Redial gate**: each redial waits (`beforeReconnect`) until the callbacks the lost connection cancelled have returned.
- **`AppTransport`** is the seam for tests: `connect(url, { signal, headers, protocols, onConnect(sender), onDisconnect(), beforeReconnect(error) })` (`beforeReconnect` receives the failure that ended the previous dial or connection, so `start()` can reject with the last dial's error) returns an async iterable of text messages across reconnects; `AppSender` has `send(message): Promise<void>` and `close(code, reason?)`.

### Messages

- **Envelopes**: each text message is one JSON object: a request `{"id","method","params"}`, a result `{"id","result"}` or an error `{"id","error"}`. Messages from the daemon are parsed with `JSON.parse` and typed, not validated; an unparseable message throws out of the receive loop, which is fatal (`onError` after `start()`).
- **IDs**: decimal strings; `bigint` internally. Each connection numbers its outgoing requests from `"1"`, strictly increasing, allocated in wire order; at `2^64 − 1` exhausted, calls fail `Unavailable`. Incoming and outgoing IDs live in separate maps.
- **Outgoing calls**: at most 256 pending per connection (`Unavailable` beyond). Each has the request deadline, including its write; a caller `signal` aborts locally without telling the daemon. A late or duplicate response for a retired ID is ignored. Answers: the `result` object, or the daemon's code as `JetstreamSpacesError`. When the connection closes, pending calls reject `Unavailable`; calls never move to a later connection, and nothing is replayed.
- **Incoming requests**: dispatched concurrently in arrival order without waiting for each other; an unknown method (including `constructor`, `__proto__`: handlers live in a `Map`) is answered `MethodNotFound`. Each operation is answered exactly once:
  - the handler's result, written and flushed;
  - a `JetstreamSpacesError` thrown by the handler: its code;
  - any other error, or a handler returning without answering: `InternalServerError`, reported to `onError`; the message carries the code only.
  - At the deadline, a pending operation is answered `Unavailable` and its handler's signal aborts (`TimeoutError`); a later `respond()` rejects `Unavailable`. An operation whose response is still being written at its deadline sits on a stalled socket: the connection is dropped at once with 1006, so the late response can never reach the daemon.
  - When the connection closes, every operation is cancelled (signal aborted, `respond()` rejects `Unavailable`).
- **Not enforced on the daemon's side** (trusted): incoming capacity, ID monotonicity, envelope shape, sizes.

### Catalogue (`listManagedSpaces`)

Params `{ limit?: number, cursor?: string }` (default limit 100). Per connection, one pager:

1. A request without `cursor` starts a traversal: release any retained snapshot, call `getCatalog()`, canonicalize each entry (`SpaceRef.parse(String(entry)).toString()`; invalid → `TypeError`), reject a space listed twice (`TypeError`: the catalogue must list each space once), sort by code unit, compute the revision, and assign a random snapshot id (`crypto.randomUUID()`). If the request was cancelled meanwhile, answer `Unavailable` and keep nothing.
2. A request with `cursor` resumes only the retained snapshot: the cursor is `<snapshotId>.<offset>`; another snapshot id, or no retained snapshot, answers `InvalidRequest`, which makes the daemon restart pagination.
3. A page is `spaces[offset, offset + limit)` with the revision, plus `cursor: "<snapshotId>.<next>"` unless it is the last page. The snapshot is retained after a non-final page and released by the final page, a new traversal, the connection closing, 60s without a valid page request, or a page whose write failed (unless a later page or traversal was served since).
4. One page is prepared at a time: an overlapping request answers `Unavailable`.
5. **Revision**: lowercase hex SHA-256 (WebCrypto) of the concatenation of `"\0" + space` for each sorted entry: equal memberships share it, any change alters it (as the Go client computes it).

Errors from `getCatalog()` or entry validation answer `InternalServerError` and go to `onError`.

### Authorization (`getAuthorization`)

Params `{ space, excludeGrantIds? }` (the space reference is split without validation: `at://<authority>/space/<type>/<skey>`). The answer is computed by the authorizer:

1. `readers = await getReaders(space, { signal })`. `undefined` → `SpaceNotManaged`.
2. For each reader, in order, skipping DIDs already tried in this request; a value that is not a DID is a `TypeError` (a bug):
   1. `session = await oauthClient.restore(did, 'auto')`, then `grantId = grantIdOf(session)`. A failure there is `NoEligibleGrant` when `isExpectedSessionError(cause)` (the OAuth client deleted the session: revoked, refresh refused, unusable) and `Unavailable` otherwise (e.g. an unreachable authorization server).
   2. If `grantId` is in `excludeGrantIds`, skip the reader (not a failure).
   3. `delegationToken = await delegationTokenProviderFor(session)(space, { signal })` (`com.atproto.space.getDelegationToken` on the user's PDS, through the session's `fetchHandler`). An `XrpcResponseError` is `Unavailable` when `shouldRetry()` (e.g. 429) or status ≥ 500, else `NoEligibleGrant` (including a scope refusal); an `XrpcFetchError` is classified by its cause as in step 2.1; any other error likewise. A token that is not nonempty well-formed UTF-8 of at most 8192 bytes (including a missing one) is `Unavailable`.
   4. `clientAttestation = await attest?.(spaceHostAud(space.spaceDid))` (`@atproto/space`; the audience is `<authority DID>#atproto_pds`).
   5. If `notifySignedOut(did)` was called for this reader since this attempt started, skip it. Otherwise answer `{ space, delegationToken, grantId, clientAttestation? }` and stop.

   A failed reader raises a `ReaderError(code, did, space, { cause })`, reported to `onReaderError`; the next reader is tried. The request's signal is checked between steps: on abort, the request ends with the abort reason.

3. No reader succeeded: answer `Unavailable` if any reader failed with `Unavailable`, else `NoEligibleGrant`.

**Result checks** (before writing): the delegation token as in step 2.3 (else `Unavailable`); `grantId` nonempty, well-formed (no lone surrogates), at most 256 Unicode code points; `clientAttestation`, when nonempty, well-formed UTF-8 of at most 8192 bytes, and omitted when empty; `space` a valid space reference; a `grantId` in `excludeGrantIds` answers `NoEligibleGrant`. Any other violation is `InternalServerError` (a bug, reported). The response is written once; it is never cached or replayed.

**Grant ID** (`grantIdOf(session)`): `base64url(SHA-256(UTF-8(JSON.stringify([session.did, key, scope]))))` without padding (43 characters), where `scope = (await session.getTokenInfo(false)).scope` and `key = JSON.stringify` of the RFC 7638 members of `session.server.dpopKey.bareJwk`, in lexicographic order: `EC` → `crv, kty, x, y`; `OKP` → `crv, kty, x`; `RSA` → `e, kty, n`. Every one of them must be present. Another key type, no key, or a missing member fails the reader with `Unavailable` (step 2.1; reported to `onReaderError`). `bareJwk` and not `publicJwk`: the latter is `undefined` for a generated private key without `key_ops`, which is what DPoP keys are. The OAuth client generates a DPoP key per authorization (`oauth-client.ts:255`) and keeps it across refreshes (`session-getter.ts:92-128`), so the ID is stable across refreshes and restarts, and changes with new consent or a narrowed scope. The daemon uses grant IDs only to exclude a grant while retrying one credential acquisition (`jetstreamspaces/worker.go:187,317,324`; at most 8, `jetstreamspaces/authorization.go:73`).

**`notifySignedOut(did)`**: marks every in-flight attempt for that DID; a marked attempt is dropped before writing (step 2.5). The mark does not outlive those attempts: later requests restore the session again, which fails once the OAuth client deleted it. Apps wire it to `new OAuthClient({ onSessionDeleted: (did) => controller.notifySignedOut(did) })` and call it explicitly for logouts handled elsewhere.

### `notifySpaceAvailable(space)`

Canonicalizes `space` (invalid → `TypeError`), sends `{"method":"notifySpaceAvailable","params":{"space"}}` once on the current connection, and resolves on `{}` once the daemon durably accepted the hint. Rejects with `JetstreamSpacesError('Unavailable')` without a connection, at capacity, or past the deadline, and with the daemon's code otherwise. It makes one attempt: the app owns retries. Per the protocol (`:152-159`): commit the space to the catalogue first; retry `Unavailable` (also returned when the daemon's bounded hint queue is full) with exponential backoff, jitter and one total deadline; stop on permanent codes (`InvalidRequest`, `MethodNotFound`) and on cancellation; resubmitting the same space after a timeout is safe; on giving up, keep the catalogue entry and report locally (periodic reconciliation recovers it).

Removing a space needs no call: omit it from the catalogue (the revision changes) and return `undefined` from `getReaders` for it.

### Internal seam

The connection loop talks to a provider with `listManagedSpaces(ctx)` and `getAuthorization({ space, excludeGrantIds }, { signal, respond(authorization) })` (`respond` writes once and resolves when flushed). The OAuth authorizer is its only implementation; a static `JetstreamSpacesController.startWithProvider(options, provider, notifySignedOut?)` starts a controller over a substitute provider (tests).

### Acceptance tests

An implementation is accepted when automated tests demonstrate every behavior below. Framework, file layout and helper names are free. Each criterion names the section that specifies it.

**Harness capabilities required:**

- **Fake daemon**: serves `/app` as the protocol describes: checks the Bearer secret (401 otherwise), refuses a second active connection (409), and records each upgrade (headers, status). Per connection, the test can send any request (including with a chosen ID) and any response, read every message received, and count pings. It can be told to refuse every upgrade with a given status, accept without selecting the subprotocol, never answer an upgrade, or stop answering pings.
- **Substitute provider**: the controller can be started over a test provider (catalogue and authorization handlers) instead of the OAuth authorizer.
- **Fake OAuth client and PDS**: sessions restorable by DID, each with a configurable DPoP public key, granted scope and restore failure; the session's `fetchHandler` answers `com.atproto.space.getDelegationToken` with a configurable response or failure, and records each call. A real key generator (e.g. `@atproto/jwk-jose`) and a keyset for confidential clients.
- **Fast reconnects**: reconnect delays can be capped (e.g. 50ms) so retries happen within a test.
- **Go fixture** (skipped when Go is unavailable): a program built from this repository that serves `/app` with the daemon's own wire peer (`internal/appwire`) and checks each authorization with the daemon's authorization source (`jetstreamspaces.NewAuthorizationSource`), reporting what it observed.

**Lifecycle and connection** ([Lifecycle](#lifecycle), [Connection](#connection)):

- **C1** The upgrade carries `Authorization: Bearer <secret>`, offers `jetstreamspaces.app.v1` and has no `Origin` header.
- **C2** `start()` resolves only once a connection is established, and `connected` is then true.
- **C3** A 401 (wrong secret) rejects `start()` with `HandshakeRejectedError` (`status` 401) after exactly one upgrade attempt; 400, 403 and 404 are not retried either.
- **C4** While the daemon answers 409 or 503 (fewer than `maxStartAttempts` times), `start()` stays pending and keeps retrying; it resolves once an upgrade is accepted. After `maxStartAttempts` consecutive failed dials (e.g. 3, with the daemon refusing with 503), `start()` rejects with the last error and stops dialing.
- **C5** A server that does not select the subprotocol never yields a connection: `start()` stays pending until `maxStartAttempts` dials have failed, then rejects.
- **C6** Aborting `signal` before the first connection rejects `start()` with the signal's reason.
- **C7** Disposal, `close()` and aborting `signal` each close the socket with code 1000, stop redialing, and resolve only after cancelled callbacks have returned; `close()` again resolves.
- **C8** A recurring refusal on a redial after `start()` reaches `onError` and stops the controller: `connected` is false and no further upgrade is attempted.
- **C9** When the daemon drops the connection, pending calls reject with `JetstreamSpacesError('Unavailable')`, the controller reconnects, and the new connection's request IDs restart at `"1"`. Nothing from the old connection is replayed (hints, proofs).
- **C10** A redial happens only after the callbacks the lost connection cancelled have returned.
- **C11** A dial whose upgrade never completes is abandoned after the handshake timeout (`HandshakeTimeoutError` reported to `onReconnect`) and retried.
- **C12** Liveness uses WebSocket ping frames, never JSON messages; a daemon that stops answering pings is replaced (`HeartbeatTimeoutError` reported to `onReconnect`).
- **C13** `websocketTransport({ onReconnect })` reports each retry with its attempt number (0, 1, …).

**Messages** ([Messages](#messages)):

- **C14** An unknown method, including `constructor` and `__proto__`, is answered `MethodNotFound`, under the request deadline like any other request (a stalled answer drops the connection, as in C19).
- **C15** Requests run concurrently: a slow handler does not delay reading or answering later requests, and responses may go out of order.
- **C16** Request IDs above 2^53 are handled exactly, up to `"18446744073709551615"`.
- **C17** A request unanswered at its deadline is answered `Unavailable`; its handler's signal aborts with a `TimeoutError`; a later `respond()` rejects with `Unavailable`; exactly one response goes out for the request.
- **C18** A handler that throws a non-protocol error, or returns without answering, is answered `InternalServerError` with no detail on the wire, and the error reaches `onError`.
- **C19** A response still being written at its deadline drops the connection with code 1006 at once; nothing reaches the daemon later; `onError` is not called; the next connection opens after that handler has returned.
- **C20** Late or duplicate responses to retired outgoing IDs are ignored and the connection stays up.
- **C21** At most 256 outgoing calls are pending: the 257th rejects with `Unavailable` while incoming requests are still served.

**Catalogue** ([Catalogue](#catalogue-listmanagedspaces)):

- **C22** One `getCatalog()` call per traversal; every page of a traversal comes from that read and carries the same revision; the default page size is 100 and `limit` 1-1000 is honored; the last page has no cursor.
- **C23** Entries may be `SpaceRef`s or strings, from sync or async iterables; pages are sorted.
- **C24** The revision equals the lowercase hex SHA-256 of the concatenated `"\0" + space` entries (checked against an independently computed value); equal memberships share a revision but not cursors.
- **C25** An invalid or stale cursor is answered `InvalidRequest`. Cursors retire on the final page, a new traversal, a disconnect, 60s without a page request, and a page whose write failed (unless a later page or traversal was served since).
- **C26** A page requested while another is being prepared is answered `Unavailable`; a traversal whose first read was cancelled keeps nothing.
- **C27** A duplicated or invalid entry is answered `InternalServerError` and reported to `onError`.

**Authorization** ([Authorization](#authorization-getauthorization)):

- **C28** `getReaders()` receives the parsed space; `undefined` is answered `SpaceNotManaged`, no readers `NoEligibleGrant`.
- **C29** The first reader whose session yields a delegation token answers; every request gets a fresh token (two requests, two PDS calls, two tokens).
- **C30** A reader whose grant ID is excluded is skipped without a PDS call; a DID listed twice is tried once; a reader that is not a DID is a bug (`InternalServerError`, `onError`).
- **C31** Session failures: revoked session or refused refresh → `NoEligibleGrant`; unreachable authorization server → `Unavailable`; each reported to `onReaderError` as a `ReaderError` carrying `did`, `space`, the code and the cause.
- **C32** PDS answers: 500, 503, a malformed body or an empty token → `Unavailable`; 400, 401 and 403 (scope) → `NoEligibleGrant`; a network failure → `Unavailable`; a session revoked during the call → `NoEligibleGrant`.
- **C33** Across failing readers, the answer is `Unavailable` if any failed transiently, otherwise `NoEligibleGrant`, regardless of order.
- **C34** `notifySignedOut(did)` during an in-flight attempt for that DID drops it before anything is written; the next reader answers; a later request tries that DID again.
- **C35** A request cancelled before it starts makes no PDS call.
- **C36** Grant IDs: 43 base64url characters; equal across restores of the same session; different after new consent (new DPoP key), with a narrowed scope, and for another DID; unchanged by JWK members outside the RFC 7638 thumbprint; derived from a real generated DPoP key; an unsupported key type, no key, or a key missing one of its thumbprint members fails the reader with `Unavailable` (reported to `onReaderError`).
- **C37** Confidential clients: the attestation verifies with the client keyset, has `typ: atproto-client-attestation+jwt`, `iss` and `sub` the client ID, `aud` `<space DID>#atproto_pds`, a 60s lifetime, and a fresh `jti` per request. `clientAttestation: false` sends none; a custom provider is used and receives that audience; a `private_key_jwt` client without keys rejects `start()`.
- **C38** Result limits: an empty, over-8192-byte (e.g. 4097 × `é`, 8194 bytes) or lone-surrogate token → `Unavailable`; an empty, 257-code-point or lone-surrogate grant ID, or an 8193-byte attestation → `InternalServerError`; an excluded grant ID → `NoEligibleGrant`; nothing is written in those cases. The largest valid result (8192-byte token and attestation, 256-code-point grant ID including astral characters) is sent intact; an empty attestation is omitted.
- **C39** `respond()` is accepted once and only during the request.

**Hints** ([`notifySpaceAvailable`](#notifyspaceavailablespace)):

- **C40** `notifySpaceAvailable(space)` sends `{ space }` with its own ID sequence (not colliding with the daemon's), resolves on `{}`, rejects with the daemon's code, rejects `Unavailable` at once when disconnected, throws `TypeError` for an invalid space, and on a caller abort rejects locally without telling the daemon.

**Options** ([Options](#options)):

- **C41** Accepted services include `http://127.0.0.1:3002`, `http://localhost`, `https://[::1]:443/`, `http://10.0.0.2`, `http://[fe80::1]` and, as in the Go client, DNS names and public addresses (`http://jetstream-spaces:3002`, `https://sync.example.com`, `http://8.8.8.8:3002`); rejected ones include `127.1`, leading zeros, a path or `/../`, an empty port or query, a port outside 1-65535, credentials, and an IPv6 zone. The URL becomes `ws(s)://…/app`.
- **C42** The broker secret is used as given (not trimmed); whitespace, control and non-ASCII characters are rejected; `requestTimeoutMs` outside (0, 12000] is a `RangeError`; all of these reject `start()` before any connection; the secret never appears in errors or in the controller's enumerable state.
- **C43** The transport installs no `lookup`, as the Go client restricts no resolved address; a `lookup` given in the transport options is passed through.

**Interop with the daemon's code** (Go fixture; skipped without Go):

- **C44** Served by the daemon's wire peer, the client answers two catalogue pages (`limit: 1`, then the returned cursor) with one revision and no final cursor; two authorizations with `excludeGrantIds: ["old"]` whose proofs the daemon's authorization source accepts; a refusal (`SpaceNotManaged`) the daemon records as `spaceNotManaged`; and `MethodNotFound` for an unknown method. A hint sent by the client is received.

## Part 2: `JetstreamSpacesStream`

`JetstreamSpacesStream` reads one jetstream-spaces daemon's private event stream and sealed archive (`network.bsky.jetstream.spaces.*`) for one space type at a time. `JetstreamSpacesIndexer` dispatches those events to typed handlers, and `JetstreamSpacesRunner` drives an indexer with durable cursor tracking. This part is meant to be complete enough to rebuild the client from scratch.

Conventions:

- **Server references** are `path:line` in `bluesky-social/jetstream-spaces` at commit `ccdfebd`, relative to the repository root. The client needs a daemon at least that recent: before `5a0a127` the Spaces endpoints required `protocolVersion=2`, which the client no longer sends, and before `1c303a7` `subscribeEvents` did not accept `spaceTypes`.
- Section numbers in this part ("section 4.4", "§9") refer to this part.
- **Dependency references** name `@atproto/*` packages (the versions this package links).
- "The client" means this package. MUST/MUST NOT are requirements on a rebuild.
- Seqs are positive integers (seq 0 is never allocated, `jetstream/internal/subscribe/cursor.go:177-180`). All seq arithmetic uses JS numbers; values up to 2^53 are exact.

### 1. Overview

```
JetstreamSpacesStream ──live()──────► subscribeEvents (WebSocket)        ──► live events
                ──snapshot()──► planSnapshot + getSegment/getBlock ──► archive events
                ──replay()────► archive, then subscribeEvents      ──► both, no gap/dup
                ──runner(indexer)──► JetstreamSpacesRunner ──► JetstreamSpacesIndexer handlers + CursorStore
```

Every read takes a **space type** (a lex-schema `Space`, or the lexicon namespace exporting it as `main`). Live subscriptions ask the daemon for that type (`spaceTypes`), but archive plans have no space filter and a bounded replay's live phase subscribes unfiltered, so the client also keeps the events of the requested type and drops the rest (section 4.4).

Internally every read is a stream of **batches**, `{ events, lastCursor }`. `events` are the events kept for the consumer, in ascending seq order. `lastCursor` is the highest seq the source has passed, including events it dropped, so the cursor watermark can move past them (section 10.2). Live reads yield one batch per received event (possibly empty); archive reads yield one batch per segment block.

### 2. Wire contract as consumed

#### 2.1 Endpoints

The daemon serves these on its private listener, unauthenticated (`jetstream/internal/jetstreamd/runtime.go:300-322`; paths `jetstream/internal/endpoint/endpoint.go:25-26,56-62`). The `network.bsky.jetstream.spaces` namespace selects the Spaces API: there is no protocol version to send, and the daemon rejects `protocolVersion` like any other unknown parameter or body field. The runtime writes segment format 2 (`jetstream/archive/archive.go:182`).

| Use           | Method                    | Path                                                    | Parameters                                                                                           |
| ------------- | ------------------------- | ------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| Live stream   | `GET` (WebSocket upgrade) | `/xrpc/network.bsky.jetstream.spaces.subscribeEvents`   | query filters, cursor, dictionary (section 2.2)                                                      |
| Archive plan  | `POST` (JSON body)        | `/xrpc/network.bsky.jetstream.spaces.planSnapshot`      | body (section 2.3); **no query parameters allowed** (`jetstream/internal/xrpcapi/protocol.go:48-50`) |
| Whole segment | `GET`                     | `/xrpc/network.bsky.jetstream.spaces.getSegment`        | query `name`                                                                                         |
| One block     | `GET`                     | `/xrpc/network.bsky.jetstream.spaces.getBlock`          | query `segment`, `blockIndex`                                                                        |
| Dictionary    | `GET`                     | `/xrpc/network.bsky.jetstream.spaces.getZstdDictionary` | query `id` only (`jetstream/internal/xrpcapi/server.go:86-87`)                                       |

Not used: `listSegments` and `getStatus`. Paths are resolved against the service origin: `new URL('/xrpc/<nsid>', service)` replaces any path in `service`. The client sends no `Authorization` and no `Origin` header. The private aggregate keeps the WebSocket library's same-host Origin check (`jetstream/internal/subscribe/handler.go:408-412`).

For `getSegment`, `getBlock` and `planSnapshot`, each query parameter must appear exactly once and be non-empty, and unknown parameters are rejected with 400 `InvalidRequest` (`jetstream/internal/xrpcapi/protocol.go:16-37`, `server.go:70-80`). `subscribeEvents` rejects unknown parameters, and repeats of `cursor`, `maxMessageSizeBytes` or `zstdDictionary`, with 400 (`jetstream/internal/subscribe/filterv2.go:168-192`). Its `spaceTypes` parameter (Spaces endpoint only) is repeatable, up to 100 exact NSIDs (`filterv2.go:182-185,258-260`).

#### 2.2 `subscribeEvents`

**URL built by the client**, once per (re)connection:

```
ws(s)://<service host>/xrpc/network.bsky.jetstream.spaces.subscribeEvents
  [?cursor=<decimal seq>]  (the first parameter present takes `?`, the rest `&`)
  [&kinds=<k>]*        (one parameter per value, in the caller's order)
  [&dids=<did>]*
  [&collections=<nsid>]*
  [&spaceTypes=<space type NSID>]  (once, the read's space type; not in a bounded replay's live phase)
  [&zstdDictionary=<id>]  (compression on, the default)
```

- The scheme is `http:`→`ws:` and `https:`→`wss:`, and the URL is built on the service **origin**.
- `spaceTypes` makes the daemon deliver only events of spaces of that type, plus unscoped account (and identity) events (`jetstream/internal/subscribe/filterv2.go:126-128`, `jetstream/internal/spacefilter/filter.go:42-55`). Events of other types therefore never reach the client, so the cursor does not advance past them.
- With compression (the default) the client sends `zstdDictionary=<id>` with the dictionary it just fetched, and every frame is binary (see **Compression** below). With `compress: false` it omits it, and every frame is text (`handler.go:201-224`).
- It never sends `maxMessageSizeBytes` (the server default 0 means no limit, `spaces/subscribeEvents.json`), and never sends a subprotocol. Negotiating one is optional; the framing is identical either way (`handler.go:394-403`).

**Cursor semantics.**

- `cursor=N` is **inclusive**: the server sends events with `seq >= N`.
- With no cursor the server starts at its tip: the next seq to be allocated, fixed before the upgrade completes (`handler.go:415-416`; `Tail.Tip` returns the read log's next seq, `jetstream/internal/subscribe/tail.go:180-194`, `jetstream/internal/ingest/readlog.go:94,116`).
- A cursor at or past the next seq is also served from the tip (`cursor.go:165-167`).
- Cursor `0` starts at seq 1 (`cursor.go:177-180`).
- A cursor inside a registered seq gap is moved up to the gap's end (`cursor.go:181-185,207-211`).
- Values `>= 1e15` are read as unix-microsecond timestamps (`jetstream/internal/seqspace/seqspace.go:14`; `cursor.go:217-269`). **The client never sends them**: a cursor outside `[0, 1e15)` throws `RangeError` (section 4.2).
- On the same data directory the server never starts below the requested seq cursor. Client-visible seqs are leased before publication, and an unclean restart registers the leased range as a gap and resumes past it (`jetstream/internal/ingest/doc.go:17-33`). This is what makes `ArchiveChangedError` sound (section 7).

**Errors before the upgrade.** These come as an HTTP status with a JSON body `{"error": name, "message": msg}` (`handler.go:130-140`). The body is not readable through the WebSocket client, which exposes only the status (`HandshakeRejectedError.status`, `@atproto/ws-client`).

| Status | Name                    | When                                                                                                                                                              | Client handling                                                                                                                       |
| ------ | ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| 400    | `InvalidRequest`        | bad parameters (`handler.go:203-214,244`, `filterv2.go`)                                                                                                          | `live()`: fatal (the iterator rejects with `HandshakeRejectedError`). `replay()` live phase: treated as `CursorTooOld` (section 6.3). |
| 400    | `CursorTooOld`          | seq cursor below the retention floor; the Spaces runtime keeps 36h of lookback (`cursor.go:197-198`, `handler.go:344`, `archive.go:186`)                          | same as above                                                                                                                         |
| 400    | `UnknownZstdDictionary` | the dictionary ID is not the daemon's current one (`handler.go:219`); only possible if the daemon changed dictionaries between the client's fetch and its upgrade | as `InvalidRequest`; the next dial (in `replay()`) refetches the dictionary                                                           |
| 503    | `ServiceUnavailable`    | bootstrap, readiness gate, warming manifest/writer, cursor resolution failure (`handler.go:259,262-267,306,337`)                                                  | retried with backoff                                                                                                                  |

**Compression** (on by default; `compress: false` disables it). Before **each** dial, the client fetches the daemon's current dictionary with `xrpc()` (`network.bsky.jetstream.spaces.getZstdDictionary`, a `GET` without parameters), so a dictionary changed by a daemon upgrade is picked up on the next reconnect:

- The response is a raw zstd structured dictionary (RFC 8878 §5), `application/octet-stream`, with `ETag: "zstd-dict-<id>"`, `X-Zstd-Dictionary-Id: <id>` and `Cache-Control: public, max-age=31536000, immutable`; it supports conditional GETs (`jetstream/internal/xrpcapi/getzstddictionary.go:44-62`). The client keeps the last dictionary it fetched (bytes, ID, ETag) on the `JetstreamSpacesStream` and sends `If-None-Match: <etag>` in the request `headers` on every attempt, retries included, so a retry picks up a new dictionary whenever the daemon has one; a `304`, which `xrpc()` reports as an `XrpcInvalidResponseError` whose `response.status` is 304 (`@atproto/lex-rpc` `response.ts:217-226`), reuses it.
- The dictionary ID is read from the dictionary itself: bytes 0-3 are the magic `0xEC30A437` (little-endian), bytes 4-7 the ID as a little-endian u32. Missing magic → `MalformedError`.
- A transient failure (one whose `shouldRetry()` is true: a network failure, or a retryable status: 408, 425, 429, 500, 502, 503, 504, 522, 524) is retried in place with the stream's `retry` policy (§5.3 defaults; `onRetry` gets `target: { kind: 'dictionary' }`), honoring `Retry-After`. It has to be: the fetch runs inside the URL function `@atproto/ws-client` awaits before each dial, and an error thrown there ends the stream instead of going through `shouldReconnect` (`ws-client` `websocket.ts:182`). A permanent failure, or exhausting `maxAttempts`, fails the read with `DictionaryFetchError { status? }`.
- A compressed read runs the WebSocket in binary mode, an uncompressed one (`compress: false`) in text mode: `@atproto/ws-client` fails a connection on a frame of the other kind (`DataModeError`).
- The upgrade then carries `zstdDictionary=<id>`. Every frame on the connection (message, info and error alike) is one binary zstd frame of the same JSON, compressed with that dictionary (`handler.go:529-542,729-748`; `jetstream/internal/subscribe/compress.go:113`). Deflate is never negotiated (`handler.go:384-391`).
- A frame is decompressed with `zstdDecompressSync(frame, { dictionary, maxOutputLength: MAX_DECODED_BLOCK_BYTES })`, trying the most recently fetched dictionary first, then the earlier ones fetched by the same read (a frame buffered from the previous connection can still name the previous dictionary). A frame no dictionary decodes is a `MalformedError`.

**Framing** (`xrpc.v1.json`, `jetstream/internal/subscribe/encoder.go:56-61,72-135,170-196`). Each frame (text, or decompressed binary) is one JSON object:

- message: `{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#<kind>", ...}}`. Payload `$type`s keep the public NSID, without `.spaces` (`spaces/subscribeEvents.json:74-80`).
- error: `{"$type":"error","error":"<Name>","message":"<text>"}`. The server closes right after sending one: `ConsumerTooSlow` (`handler.go:772`) or `InternalError` (`handler.go:665,669,682`).
- info: a message whose payload `$type` is `#info`, `{"name","message?"}`, carrying no seq. It is only sent for clamped timestamp cursors (`handler.go:511-524`).

The server pings every 30s (`handler.go:32`), answers client pings, and closes the connection on any client data frame (`handler.go:484-490`).

**Payloads as received** (lexicon `jetstream/lexicons/network/bsky/jetstream/subscribeEvents.json:69-188`; encoder `encoder.go:72-135`). `time` is RFC 3339 UTC with exactly six fractional digits (`encoder.go:50`), rendered from the event's display time.

| `$type` fragment | Fields                                                                    | Notes                                                                                                                                                                        |
| ---------------- | ------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `#commit`        | `seq, did, space?, time, rev, operation, collection, rkey, record?, cid?` | `record` (atproto JSON, `encoder.go:152-160`) and `cid` are present unless `operation` is `delete`. `space` is absent for public records, which the daemon does not produce. |
| `#sync`          | `seq, did, space?, time, sync: {did, rev, seq, time}`                     | the daemon writes `seq: 0` and an RFC 3339 `time` into the payload (`jetstreamspaces/repo.go:258-263`)                                                                       |
| `#scope`         | `seq, time, space, operation, did?, cause?, lastKnownRev?`                | `operation` is `repoRemoved` (has `did`) or `spaceDeleted` (no `did`)                                                                                                        |
| `#account`       | `seq, did, time, account: {did, active, status?, seq?, time?}`            | unscoped; recovery-generated accounts omit `seq` and `time` (`jetstreamspaces/account_recovery.go:223-237`)                                                                  |
| `#identity`      | —                                                                         | the lexicon allows it; the daemon emits none (no `KindIdentity` producer in `jetstreamspaces/`). The client skips it.                                                        |
| `#info`          | `name, message?`                                                          | see above                                                                                                                                                                    |

Known causes are listed below. Others MUST be accepted.

| Scope operation | Cause                         | Producer                                           |
| --------------- | ----------------------------- | -------------------------------------------------- |
| `repoRemoved`   | `catalogueWithdrawn`          | `jetstreamspaces/scheduled_work.go:196`            |
| `repoRemoved`   | `authorityInventoryWithdrawn` | `jetstreamspaces/receiver.go:651`, `worker.go:676` |
| `spaceDeleted`  | `authenticatedAuthority`      | `jetstreamspaces/receiver.go:439`                  |

**Server-side filtering**, which the client relies on (`filterv2.go:108-140,168-255`):

- `kinds` is the set of message kinds to send; omitted means all.
- `dids` filters by `did`, except that a `scope` event with no `did` (`spaceDeleted`) always passes.
- `collections` applies to commits with a non-empty collection only.
- Combining `collections` with a `kinds` list that excludes `commit` is a 400.
- Limits: at most 5 kinds, 10 000 dids and 100 collections (`jetstream/internal/subscribe/filter.go:26-29`, `filterv2.go:202,215`).
- Server-side visibility hides scoped events of `deactivated` authors; unscoped events (accounts) are always delivered (`jetstream/internal/jetstreamd/visibility.go:48-55`).

#### 2.3 `planSnapshot`

Request: `xrpc(agent, planSnapshot, { body, validateResponse: false })` (`POST`, `content-type: application/json`). The body is a JSON object with only these fields (`spaces/planSnapshot.json:8-57`; unknown fields → 400, `protocol.go:74-91`). It carries no `$type`: the daemon accepts one only for the public `network.bsky.jetstream.planSnapshot`, and rejects `null` filter values:

| Field         | Sent when                                         |
| ------------- | ------------------------------------------------- |
| `kinds`       | non-empty list                                    |
| `dids`        | non-empty list                                    |
| `collections` | non-empty list                                    |
| `afterSeq`    | non-zero (exclusive lower bound; omitted means 0) |
| `beforeSeq`   | defined (inclusive upper bound)                   |

Response (`lexicons/network/bsky/jetstream/spaces/planSnapshot.json:58-92`; the segment and block-range definitions it references are in `jetstream/lexicons/network/bsky/jetstream/planSnapshot.json:69-98`):

```
{ plannedThroughSeq: int, sealedTipSeq: int, stats: {...},
  segments: [ { name, index, checksum (16 hex), formatVersion? (1|2, missing = 1),
                minSeq, maxSeq, mode: "segment" | "blocks",
                blocks?: [ { first, last } ] } ] }
```

Server behavior relied on:

- `sealedTipSeq` is the highest `maxSeq` across sealed segments, capped by `beforeSeq` (`jetstream/internal/manifest/plan.go:154-172`).
- `plannedThroughSeq` equals `sealedTipSeq` unless the page was truncated, in which case it is the `maxSeq` of the last admitted unit (`plan.go:175,184-265`). A page always admits at least one unit (`plan.go:187-195`).
- Only segments whose seq range overlaps `(afterSeq, beforeSeq]` are planned (`plan.go:271-282`). The plan is one-sided: a planned block can contain rows outside the window and rows that don't match the filters.
- `beforeSeq <= afterSeq` is a 400 (`jetstream/internal/xrpcapi/plansnapshot.go:153`).
- `collections` combined with a `kinds` list lacking `commit` is a 400 (`plansnapshot.go:134`).
- At most 5 kinds (`plansnapshot.go:23`).
- The Spaces runtime plans a whole segment when at least 80% of its blocks match (`archive.go:191`).
- Errors are XRPC JSON `{error, message}` with a non-2xx status.

The response is trusted: the client does not validate it against the schema.

#### 2.4 `getSegment` and `getBlock`

|              | Query                             | Success                                                           |
| ------------ | --------------------------------- | ----------------------------------------------------------------- |
| `getSegment` | `name`                            | 200 with the whole sealed `.jss` file                             |
| `getBlock`   | `segment`, `blockIndex` (decimal) | 200 with exactly one stored zstd frame, without its length prefix |

`getBlock` is called with `xrpc()`; its `application/octet-stream` output arrives buffered as a `Uint8Array`. `getSegment` is fetched with the agent's `fetch` and streamed (the exception in [Package](#package)). **NOTE**: switch `getSegment` to `xrpc()` if and when it supports streaming responses.

`getSegment` errors: 404 `SegmentNotFound`. `getBlock` errors: 404 `SegmentNotFound` / `BlockNotFound` (`jetstream/internal/xrpcapi/getsegment.go:45`, `jetstream/internal/xrpcapi/getblock.go:84,125`).

Both are served through `http.ServeContent`, so `Range`/`If-Range` work (`getsegment.go:97`, `getblock.go:167`). `ETag` is the quoted 16-hex segment checksum for a segment (`getsegment.go:87`) and `"<checksum>:<blockIndex>"` for a block (`getblock.go:154`). Both send `Jetstream-Format-Version` (`getsegment.go:84`, `getblock.go:116`).

**Headers the client reads:**

- `ETag` from the first 200 response of a segment download.
- `Content-Range` from a 206 resume.
- `Retry-After` on retryable failures.

The format version header is **not** checked: the daemon is trusted, and blocks identify their own format (section 5.4).

#### 2.5 Record representations and CIDs

- **Live**: `commit.record` is atproto JSON, with links as `{"$link": cid}` and bytes as `{"$bytes": base64}`, produced from the stored DAG-CBOR by the server (`encoder.go:152-160`). `commit.cid` is supplied by the server, computed over the stored bytes (`encoder.go:161`).
- **Archive**: the record is the stored, byte-exact DAG-CBOR payload. The client computes `cid` as CIDv1 with codec `0x71` (dag-cbor) and multihash sha2-256 (`0x12`) over the payload bytes, then `.toString()` (multibase base32, starting `bafyrei`). This equals the live `cid` of the same row.
  - **When**: `cid` is a lazy, cached, enumerable getter on the commit, computed with `node:crypto`'s synchronous SHA-256 on first read, so no hash is computed unless read.
- All events that carry records expose them in their JavaScript notation, decoded from live JSON or archive DAG-CBOR as needed.

#### 2.6 Time

Events carry `time` as a `DatetimeString`:

- **Live**: the server's string, passed through.
- **Archive**: the client renders the display time, which is `indexedAt` if non-zero, else `witnessedAt` (`jetstream/segment/event.go:99`), both in unix µs:

```
seconds = floor(us / 1e6); frac = us - seconds*1e6
time    = new Date(seconds*1000).toISOString().slice(0, 19) + '.' + pad6(frac) + 'Z'
```

This matches the live format `2006-01-02T15:04:05.000000Z` (`encoder.go:50`).

### 3. Event model as yielded

```ts
type Kind = 'commit' | 'sync' | 'scope' | 'account' // no 'identity'

interface EventBase {
  kind: Kind
  seq: number
  time: DatetimeString
}

interface CommitEvent<TSpace extends Space, TCommit> extends EventBase {
  kind: 'commit'
  did: DidString
  space: SpaceRefOf<TSpace>
  commit: TCommit
}
interface SyncEvent<TSpace extends Space> extends EventBase {
  kind: 'sync'
  did: DidString
  space: SpaceRefOf<TSpace>
  sync: Sync
}
interface ScopeEvent<TSpace extends Space> extends EventBase {
  kind: 'scope'
  space: SpaceRefOf<TSpace>
  scope: Scope
}
interface AccountEvent extends EventBase {
  kind: 'account'
  did: DidString
  account: AccountStatus
}

type CommitOperation = 'create' | 'update' | 'delete'
interface CommitBase {
  operation: CommitOperation
}

interface DeleteCommit<
  TCollection extends NsidString = NsidString
> extends CommitBase {
  operation: 'delete'
  collection: TCollection
  rkey: RecordKeyString
  rev: TidString
}
interface PutCommit<
  TRecord extends TypedLexMap = TypedLexMap
> extends CommitBase {
  operation: 'create' | 'update'
  collection: TRecord['$type'] & NsidString // the schema's NSID when validated
  rkey: RecordKeyString
  rev: TidString
  cid: CidString
  record: TRecord
}
// `valid` discriminates the three kinds of put: true (validated), false
// (rejected by its schema), undefined (no schema).
interface ValidPutCommit<
  TRecordSchema extends RecordSchema = RecordSchema
> extends PutCommit<InferOutput<TRecordSchema>> {
  validationError?: never
  valid: true
}
interface InvalidPutCommit<
  TRecordSchema extends RecordSchema = RecordSchema
> extends PutCommit<TypedLexMap<TRecordSchema['$type']>> {
  validationError: LexValidationError // from @atproto/lex-schema
  valid: false
}

// Records checked to be `$type`'d objects only (no schema): weakly typed.
type UnvalidatedCommit = (PutCommit | DeleteCommit) & {
  validationError?: never
  valid?: undefined
}

type TypedCommit<TRecordSchema extends RecordSchema = RecordSchema> =
  // If TRecordSchema is a union, distributes over each member.
  TRecordSchema extends unknown
    ?
        | ValidPutCommit<TRecordSchema>
        | InvalidPutCommit<TRecordSchema>
        | DeleteCommit<TRecordSchema['$type']>
    : never

interface Sync {
  did: DidString
  rev: TidString
  time?: DatetimeString
}
interface AccountStatus {
  did: DidString
  active: boolean
  status?: string
  time?: DatetimeString
}
type ScopeCause =
  | 'catalogueWithdrawn'
  | 'authorityInventoryWithdrawn'
  | 'authenticatedAuthority'
  | (string & {})
type Scope =
  | {
      operation: 'repoRemoved'
      did: DidString
      cause?: ScopeCause
      lastKnownRev?: string
    }
  | { operation: 'spaceDeleted'; cause?: ScopeCause; lastKnownRev?: string }

type EventOf<TSpace extends Space, TCommit> =
  | CommitEvent<TSpace, TCommit>
  | SyncEvent<TSpace>
  | ScopeEvent<TSpace>
  | AccountEvent

type UnvalidatedEvent<TSpace extends Space> = EventOf<TSpace, UnvalidatedCommit>
type TypedEvent<
  TSpace extends Space,
  TRecordSchema extends RecordSchema
> = EventOf<TSpace, TypedCommit<TRecordSchema>>

// What a read yields for its `collections` filter `C` (section 8.1): each
// record schema in `C` types its commits as `TypedCommit<schema>`; each NSID
// string types its commits as `UnvalidatedCommit` narrowed to that
// collection; with no filter, every commit is an `UnvalidatedCommit`.
type SpaceEvent<
  TSpace extends Space,
  C extends readonly CollectionFilter<TSpace>[] = readonly []
> = EventOf<TSpace, CommitFor<C>> // CommitFor: the per-entry mapping above
```

Every type above is exported (section 11); exporting the helpers `EventOf`, `CommitBase` and `CommitFor` is optional.

Event envelopes come from the trusted daemon and have the shape described above; they are decoded, not validated (section 4.3). Records are different: users author them and the daemon only forwards them, so they are **always** validated (this cannot be turned off), and always exposed as JavaScript atproto data, converted with `@atproto/lex-json` or `@atproto/lex-cbor` as needed (no CBOR bytes, no `{ $link }` objects). Wire records never leave the package.

- **With a record schema** (`TypedEvent`, strongly typed): the record is validated against the schema, record key included. A valid record makes a `ValidPutCommit`; one the schema rejects is still yielded, as an `InvalidPutCommit` carrying its `validationError`.
- **Without a schema** (`UnvalidatedEvent`, weakly typed): the record is only checked to be an object with a non-empty string `$type`, and is typed `TypedLexMap`.
- **In both cases**, a record that is not valid atproto data, or not a `$type`'d object, has no representation in these types: it is skipped and reported through `onError` as a `RecordValidationError` (section 8.3).

### 4. Live reads (`live()`)

#### 4.1 Pipeline

`live(space, options)`: It returns a generator that:

1. returns immediately if `options.signal` is already aborted;
2. awaits `options.cursor?.load()` → `start`;
3. runs the live source (4.2) with `cursor = start`, `dedupFloor = start`, the server filters, transport, signal, `onError` and `onInfo`;
4. maps each received event through the space filter (4.4), producing the batch `{ events: kept ? [kept] : [], lastCursor: ev.seq }`;
5. converts batches into yielded events (section 8.3).

#### 4.2 Live source algorithm

Inputs: `service`, `collections` (NSIDs), `dids`, `kinds`, `cursor?`, `dedupFloor?`, `transport`, `dictionary?` (the stream's dictionary cache; absent with `compress: false`), `signal`, `onError`, `onInfo`.

At the first pull:

- Check the filters (section 4.5).
- Check `cursor` and `dedupFloor`: each, when defined, must satisfy `0 <= v < 1e15`, else throw `RangeError('cursor <v> is not a seq')`.

State: `lastSeq = dedupFloor` (the highest delivered seq, which is both the dedup floor and the next reconnect cursor) and `requested` (the cursor of the current connection).

`getUrl()` is called, and awaited, by the transport once per (re)connection:

```
requested = lastSeq ?? cursor          // undefined → no cursor param (the tip)
dict = compress ? await fetchDictionary() : undefined   // section 2.2, Compression
return url(cursor=requested?, kinds*, dids*, collections*, spaceTypes*,
           zstdDictionary=dict?.id)
```

Frame loop (`for await chunk of transport.stream(getUrl, signal)`):

```
if signal.aborted: return
try ev = decode(chunk)              // section 4.3
catch err: onError?.(err); continue // malformed or error frame: report, skip
if ev is SKIP: continue
if ev is info: onInfo?.(ev.info); continue   // no cursor movement
if requested !== undefined && ev.seq < requested:
    throw ArchiveChangedError(expectedSeq = requested, receivedSeq = ev.seq)
if lastSeq !== undefined && ev.seq <= lastSeq: continue   // inclusive overlap
lastSeq = ev.seq
yield ev
```

The whole loop is wrapped so that any rejection, including the transport rejecting with the abort reason, ends the generator **normally** if `signal.aborted`, and is rethrown otherwise. If `signal` is undefined, an internal never-aborting signal is used.

Buffered frames from a previous connection can arrive after `getUrl` ran for the next one. They are not misclassified: their seqs exceed the `lastSeq` captured in `requested`.

#### 4.3 Frame decoding

On a compressed read, a binary frame is first decompressed with the read's dictionaries (section 2.2, Compression). Then decode the text (a string, or UTF-8 bytes on an uncompressed read) as JSON.

| Input                                                                                | Result                                                                                                       |
| ------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------ |
| JSON parse failure                                                                   | `MalformedError('decode live frame')`                                                                        |
| A JSON value that is not an object (null, number, string, boolean)                   | `MalformedError('live frame is not an object')`                                                              |
| `$type === 'error'`                                                                  | `XrpcSubscriptionError(code = String(error ?? 'unknown'), message = message == null ? '' : String(message))` |
| `$type !== 'message'` (arrays included)                                              | skipped                                                                                                      |
| payload `$type` is `#info`                                                           | info `{ name: String(name ?? 'unknown'), message?: String(message) }`                                        |
| payload `$type` is not `#commit`, `#sync`, `#scope` or `#account` (e.g. `#identity`) | skipped                                                                                                      |
| `seq` not a positive safe integer                                                    | `MalformedError`                                                                                             |

Per kind:

- `#commit`:
  - `operation === 'delete'` → `{operation, collection, rkey, rev}`.
  - `create`/`update` require `record !== undefined` and `cid !== undefined`, else `MalformedError`.
  - Any other operation → `MalformedError`.
  - `space` becomes `space || undefined`.
- `#sync` → `Sync`, as in section 3.
- `#scope`:
  - `repoRemoved` requires a non-empty `did`, else `MalformedError`.
  - `spaceDeleted` takes no author.
  - Any other operation → `MalformedError`.
- `#account` → `active` must be a boolean, else `MalformedError`.

#### 4.4 Space-type filtering

The filter applies to every read, after decoding.

- `account` events always pass, unchanged.
- Every other event passes only if `spaceTypeOf(ev.space) === schema.nsid`, where `spaceTypeOf(s) = s ? s.split('/', 5)[4] : undefined`. Public (space-less) commits and syncs therefore never pass. A kept event gets `space` replaced by its `SpaceRef` (section 3).
- Dropped events still advance `lastCursor`.

Archive rows are pre-filtered by the same rule during decoding (section 5.6), so the filter only converts `space` there.

#### 4.5 Filters: server versus client

| Filter        | Sent to the server                                            | Applied by the client                      | Validation (errors)                                                                                                                                                                                                                                                                                                           |
| ------------- | ------------------------------------------------------------- | ------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| space type    | live: yes (`spaceTypes`). planSnapshot, bounded live: no      | always (4.4)                               | —                                                                                                                                                                                                                                                                                                                             |
| `collections` | live: yes. planSnapshot: yes. bounded replay's live phase: no | archive rows: yes. bounded live phase: yes | each entry must name a collection the space type declares; a namespace wildcard `ns.*` is rejected, since it names no record type → `TypeError('jetstream-spaces: <nsid> is not a collection of <space>')`, thrown synchronously by `live()`/`snapshot()`/`replay()`. Duplicates are collapsed. More than 100 → `RangeError`. |
| `kinds`       | live: yes. planSnapshot: yes. bounded live phase: no          | archive and bounded live phase: yes        | more than 5 → `RangeError`. With `collections` non-empty and `kinds` non-empty but lacking `'commit'` → `TypeError('collections filter can never apply: kinds excludes 'commit' ...')`. Values outside `Kind` are a type error.                                                                                               |
| `dids`        | same as `kinds`                                               | same as `kinds`                            | more than 10 000 → `RangeError`                                                                                                                                                                                                                                                                                               |

The limit and conflict checks run at the first pull of the live source, and again before each `planSnapshot`. The rules mirror the server's 400s, so a bad filter fails locally instead of being misread as `CursorTooOld` inside a replay. The client caps `kinds` at 5, as the server does, although the client's `Kind` has only 4 values.

Client-side filter semantics, identical to the server's (`filterv2.go:108-140`):

- `kinds` matches the event kind.
- `dids` matches `did`, except a `scope` without an author always passes.
- `collections` is an exact NSID match, applied to commits with a non-empty collection.

#### 4.6 Transport

```ts
interface LiveTransport {
  stream(
    getUrl: () => Promise<string>,
    signal: AbortSignal,
    dataMode: 'binary' | 'text' // binary when compressed (section 2.2)
  ): AsyncIterable<Uint8Array | string>
}
function websocketLiveTransport(
  options?: WebsocketLiveTransportOptions
): LiveTransport
```

The default transport is `websocket(getUrl, {...resolved, signal})` from `@atproto/ws-client`. That function calls, and awaits, `getUrl()` on every (re)connection. Resolved options are the caller's ws-client options with these defaults:

| Option                | Default                                                                                                                                                            | Reason                                                                                              |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------- |
| `dataMode`            | the read's mode (forced): `'binary'` when compressed, `'text'` with `compress: false`                                                                              | a frame of the other kind is a fatal `DataModeError`                                                |
| `idleTimeoutMs`       | `false` (disabled); if a number, it must be `> 0`, else `RangeError`                                                                                               | the daemon's stream is legitimately silent while nothing changes; liveness comes from the heartbeat |
| `heartbeat`           | ws-client default: protocol ping every 10 000 ms (`DEFAULT_HEARTBEAT_INTERVAL_MS`), timeout capped at the interval                                                 |                                                                                                     |
| `shouldReconnect`     | `liveShouldReconnect`                                                                                                                                              |                                                                                                     |
| `maxReconnectSeconds` | ws-client default 64. Backoff before retry `n` (counter reset after a connection lived `stableConnectionMs`, default 0) is `min(1000·(2^n + U(-0.5, 0.5)), maxMs)` |                                                                                                     |
| `maxPayload`          | ws-client default (100 MiB)                                                                                                                                        |                                                                                                     |
| `headers`             | none; the caller's upgrade headers are passed through (Node)                                                                                                       |                                                                                                     |

`liveShouldReconnect(error)`:

1. If `error` is a `HandshakeRejectedError`, return `status >= 500`. Every 4xx is final; 5xx (`ServiceUnavailable`) is retried.
2. Else return `true` for a `CloseError` with code 1000: a daemon restart closes normally, and the cursor makes the redial seamless.
3. Else defer to ws-client's `defaultShouldReconnect`: socket errors, liveness timeouts and closes other than the fatal codes 1000/1002/1003/1007/1009 are retried; buffer overflow, oversized message, data-mode errors and errors outside ws-client's taxonomy are fatal.

When the server sends an error frame and closes, the client reports `XrpcSubscriptionError` to `onError`, and the close is retried (it is not a 1000 close).

### 5. Archive reads (`snapshot()`)

#### 5.1 Parameters resolved at the first pull

1. **Decompression**: archive blocks are decompressed with `node:zlib`'s `zstdDecompressSync` (section 5.4).
2. **Buffer budget**: `snapshotBufferBytes ?? 64 MiB`, which must be `> 0`, else `RangeError`. The head download limit and the prefetch (tail) limit are each `ceil(budget / 2)`. `blockConcurrency ?? 4` must be a positive safe integer, else `RangeError`.
3. **Window**: `afterSeq = options.afterSeq ?? await options.cursor?.load() ?? 0`, and `beforeSeq = options.beforeSeq`. Each must be a non-negative safe integer when defined, else `RangeError`.
4. **Fetch**: `fetch ?? globalThis.fetch`.

#### 5.2 Planning (`planPages`)

The plan **pin** is `{ sealedTip?: number }`, shared by every plan of one read, re-plans included.

```
cursor = afterSeq
if beforeSeq !== undefined && beforeSeq <= cursor: return          // empty window: no request
pinned = undefined
loop:
  page = planSnapshot({kinds, dids, collections, afterSeq: cursor,
                       beforeSeq: pinned ?? beforeSeq})
  tip = beforeSeq === undefined ? page.sealedTipSeq : min(page.sealedTipSeq, beforeSeq)
  if pin.sealedTip !== undefined && tip < pin.sealedTip:
      throw ArchiveChangedError(pin.sealedTip, tip)                 // sealed tip moved back
  if pinned === undefined: pin.sealedTip = pinned = tip
  yield page
  prev = cursor; cursor = page.plannedThroughSeq
  if cursor >= pinned: return                                       // incl. empty archive (0 >= 0)
  if cursor <= prev: throw Error('jetstream-spaces: planSnapshot made no progress: ...')
```

A first page whose tip is below `afterSeq` is legitimate: the cursor was saved from the live tail. It plans nothing.

`planSnapshot` failures are **not retried** and end the read: each is the `XrpcFailure` thrown by `xrpc()`.

#### 5.3 Downloads

A plan entry with `mode: 'segment'` becomes one `getSegment` download. `mode: 'blocks'` becomes one `getBlock` download per index in each `{first, last}` range, inclusive. Any other mode throws `MalformedError('unknown plan entry mode ...')`, because skipping an entry would silently lose its seq range.

**Retry policy** (archive downloads, and the live stream's dictionary fetches, section 2.2):

```ts
interface RetryPolicy {
  maxAttempts?: number /* Infinity */
  baseDelayMs?: number /* 250 */
  maxDelayMs?: number /* 30_000 */
  onRetry?: (
    err: Error,
    info: {
      attempt: number
      delayMs: number
      target:
        | { kind: 'segment'; name }
        | { kind: 'block'; name; blockIndex }
        | { kind: 'dictionary' }
    }
  ) => void
}
```

- **Retryable**: for `getBlock`, an `XrpcFailure` whose `shouldRetry()` is true (a transport failure, or a status in `RETRYABLE_HTTP_STATUS_CODES` from `@atproto/lex-client`: 408, 425, 429, 500, 502, 503, 504, 522, 524); for `getSegment`'s `fetch`, a transport failure or one of those statuses.
- **Not retryable**: aborts (checked on the signal first: `xrpc()` reports an aborted fetch as an `XrpcFetchError`, whose `shouldRetry()` is true) and any other status. A `getBlock` body that breaks while being read after a 200 surfaces as an `XrpcInvalidResponseError` (not retryable): its download fails and the read re-plans (section 5.7).
- **Delay**: with a parseable `Retry-After` (seconds, or an HTTP date), `min(maxDelayMs, retryAfterMs)`. Otherwise full jitter, `random() · min(maxDelayMs, baseDelayMs · 2^(attempt-1))`. The delay is abortable.
- Exhausting attempts, or a non-retryable failure, throws `DownloadError(message, { cause, status? })`.

**`getBlock`** is one `xrpc()` call per attempt, its body buffered; failures are `XrpcFailure`s.

**`getSegment`** streams the body over the agent's `fetch`, not `xrpc()` (see [Package](#package)); **NOTE**: switch to `xrpc()` if and when it supports streaming responses.

**Scheduler (`blockSource`).** Downloads are emitted strictly in plan order. Plan entries partition seq space in ascending order, so frames come out in seq order without a reorder buffer.

- The **head** download streams its frames to the consumer. Downloads behind it are **prefetched** ("tails").
- In flight at once: at most **1 segment** download and at most **`blockConcurrency` (default 4, a positive integer)** block downloads.
- Admission is in order: the next download starts only while its own kind's budget allows. The scheduler never skips ahead.
- Each prefetch buffers frames up to a byte limit (the head gets the head limit, tails the tail limit; default 32 MiB each), then pauses its reader until frames are consumed.
- **Error**: a failure is raised at its ordered position, after the frames already delivered. A `DownloadError` without `entry` is re-wrapped with `entry` set to the failing plan entry.
- **Teardown** (completion, abort, error, or the consumer stopping): every in-flight prefetch is drained to completion, discarding frames and swallowing its errors, before the generator returns. Prefetched downloads therefore finish even after a consumer `break` (section 13).

#### 5.4 Segment file format

The decoder needs exactly the following. Integers are little-endian.

**Sealed segment file.**

```
[0..256)  header (ReservedHeaderBytes = 256; files below are in jetstream/segment/: writer.go:31)
          0..4   magic "jss0"                      (writer.go:36, header.go:39)
          4..12  u64 checksum; 0 = active (unsealed) segment → reject  (header.go:41,78)
          12..14 u16 version: 1 or 2, anything else → reject             (header.go:42)
          14..18 u32 blockCount   18..22 u32 eventCount
          58..66 u64 footerOffset 90..98 u64 blockIndexOffset (must equal footerOffset)
                                                                         (header.go:43-54)
[256..footerOffset)  blocks, each: u64 length L, then L bytes = one zstd frame
                                                                         (writer.go:564,683)
[footerOffset..)     footer; starts with the block index: blockCount entries of 52 bytes
                     { u64 offset (of the length prefix), u32 compressedSize, u32 uncompressedSize,
                       u32 eventCount, u64 minSeq, u64 maxSeq, i64 minWitnessedAt, i64 maxWitnessedAt }
                                                                         (footer.go:39-58)
```

- **Streaming a segment** (`getSegment`): read the 256-byte header, then walk `[u64 len][frame]` pairs from offset 256 while `consumed < footerOffset` and fewer than `blockCount` frames have been emitted. A frame that would cross `footerOffset` is `MalformedError`, and so is an early end of input. Exactly `blockCount` frames must be read. The footer is never parsed when streaming. Input chunks can split anywhere, so the reader buffers and copies frame bytes out.
- **Random access** (for whole-file decoding): entry `i` lives at `blockIndexOffset + 52·i`. Require `frameOff >= 256`, `frameOff <= footerOffset − 8`, and `compressedSize <= footerOffset − frameOff − 8`. The frame starts at `frameOff + 8` (`blockframe.go:59,86,95`).

**Decompression.** Each block is one zstd frame. It is decompressed with a cap of **1 GiB** (`MAX_DECODED_BLOCK_BYTES = 2^30`, matching the server's `maxDecodedBlockBytes`, `jetstream/segment/zstd.go:23`). `zstdDecompressSync` gets the cap as `maxOutputLength`. An `ERR_BUFFER_TOO_LARGE` failure, or a result larger than the cap, becomes `MalformedError('decompressed block exceeds size cap')`. Any other decompression failure becomes `MalformedError('invalid zstd frame')`.

**Block body** (`jetstream/segment/block.go:111-188` encode, `369-630` decode; `version.go:30-50`):

```
u32 n
if n == 0xFFFFFFFF:                       // format 2 escape (impossible v1 count)
    u16 version (must be 2), u16 reserved (must be 0), u32 n,
    u32 dictCount (1 <= dictCount <= n+1), dictCount × { u16 len, len bytes UTF-8 }
    entry 0 MUST be "" (the public / unscoped namespace)       (block.go:387,403)
n <= 2^18 (262 144)                        (block.go:351)
remaining bytes >= n × (v1: 34 | v2: 40)   (fixed columns)
if n == 0: no more bytes allowed; empty block (v1: 4 bytes; v2: 18 bytes, block.go:331-339)
fixed columns, each n entries, in order:
    u64 seq · i64 witnessedAt (µs) · i64 indexedAt (µs; 0 = none) · u8 kind
    [v2: u32 spaceId < dictCount]
    collectionLen (v1 u8 | v2 u16) · u16 didLen · rkeyLen (v1 u8 | v2 u16) · u8 revLen · u32 payloadLen
variable columns, concatenated in order:
    collections · dids · rkeys · revs · payloads
no trailing bytes
```

Kind codes (`jetstream/segment/event.go:8-15`):

| Code | Name          | Rendered as                                    |
| ---- | ------------- | ---------------------------------------------- |
| 1    | Create        | commit `create`                                |
| 2    | Update        | commit `update`                                |
| 3    | Delete        | commit `delete`                                |
| 4    | Identity      | — (dropped)                                    |
| 5    | AccountStatus | `account`                                      |
| 6    | Sync          | `sync`                                         |
| 7    | CreateResync  | commit `create` (a sync's replacement records) |
| 8    | Scope         | `scope`; **format 2 only**                     |

A kind outside `1..7` (v1) or `1..8` (v2) is `MalformedError('invalid kind <k>')`. Any other structural violation (bad version, reserved field, dictionary size, entry 0, space id out of range, short buffer, trailing bytes) is a `MalformedError`.

A block's own escape determines its format. The client does not cross-check it against the header version or the plan's `formatVersion` (the daemon is trusted).

**Row decoding with a selector.** For efficiency:

- Collections, dids and the space (a dictionary lookup) are decoded for every row, because the selector needs them.
- For rows the selector rejects, rkeys, revs and payloads are skipped by length; the column walk still advances.
- Kept payloads are copied out of the decompressed buffer.
- The decoder also returns `lastSeq`: the maximum seq of rows inside the read's seq window, kept or not (0 if none). Without a selector, it covers all rows.

Row fields as stored (`jetstream/segment/event.go`; producers in `jetstreamspaces/`):

- Commits carry `space, did, collection, rkey, rev`, plus the payload (the DAG-CBOR record) unless the row is a delete. A delete has no payload.
- Sync carries `space, did, rev` and a CBOR payload `{did, rev, seq: 0, time}` (`jetstreamspaces/repo.go:258-263`).
- AccountStatus carries `did` and a CBOR payload `{did, active, status?, seq?, time?}`, with `space = ""` (`jetstreamspaces/account.go:431`, `account_recovery.go:223-237`).
- Scope carries `space`, `did` (empty for `spaceDeleted`) and a canonical DAG-CBOR payload `{cause?, operation, lastKnownRev?}` (`jetstream/segment/scope.go:31-58`; producers `jetstreamspaces/manager.go:1001-1033`, `receiver.go:438-444`).

#### 5.5 Row to event

The rendering follows the live encoder's (`encoder.go:72-135`). Here `time` is per section 2.6, and `space = row.space || undefined`.

- **Create / Update / CreateResync**: `{ kind: 'commit', did, space, commit: { operation, collection, rkey, rev, record: payload, cid } }`. A missing payload is a `MalformedError`.
- **Delete**: `commit: { operation: 'delete', collection, rkey, rev }`.
- **Sync**: decode the CBOR payload (an empty payload is `{}`) → `sync: { did: m.did ?? row.did, rev: m.rev ?? row.rev, time?: m.time }`.
- **AccountStatus**: decode → `active` must be a boolean, else `MalformedError('account event missing required field active ...')` → `account: { did: m.did ?? row.did, active, status?, time? }`.
- **Scope**: `row.space` must be non-empty, else `MalformedError`. Decode → `Scope` via the same rules as live (section 4.3), with the author from `row.did`.
- A CBOR decode failure is `MalformedError('decode <what> payload (seq=...)')`.

In archive reads, decode errors are **fatal**: they propagate after the batches already yielded, and are not re-planned.

#### 5.6 Archive row selector

The window is mutable, `{ afterSeq, beforeSeq? }`: `inWindow(seq) = seq > afterSeq && (beforeSeq === undefined || seq <= beforeSeq)`. `keepRow(collection, did, kind, seq, space)` applies, in order:

1. `inWindow(seq)`. The plan is one-sided at the seq level, so a planned block can straddle the window.
2. The kind must render (identity rows are dropped) and be in `kinds` when given.
3. Every row except accounts must satisfy `spaceTypeOf(space) === spaceType`.
4. If `dids` is given, the row's `did` must be in it, unless the row is a scope row with an empty did.
5. Commit rows with a non-empty collection must match `collections` exactly (an empty list matches all).

#### 5.7 Snapshot algorithm (`archiveBatches`)

```
maxReplans = options.maxReplans ?? 50; replans = shared counter (starts at 0)
resume = afterSeq; lastEmitted = resume; window = { afterSeq: resume, beforeSeq }
loop:
  if aborted: return pin.sealedTip
  window.afterSeq = resume                       // prune rows already delivered
  try:
    for page of planPages(afterSeq = resume, beforeSeq, pin):
      for frame of blockSource(page.segments):
        { rows, lastSeq } = decode(frame, selector)
        if lastSeq == 0: continue                 // no in-window rows in this block
        events = rows → events (5.5)              // CIDs per 2.5
        lastEmitted = max(lastEmitted, lastSeq)
        yield { events, lastCursor: lastSeq }     // may be empty: the watermark still moves
    return pin.sealedTip
  catch err:
    if aborted: return pin.sealedTip
    if err is not DownloadError: throw err
    onError?.(err)
    resume = max(lastEmitted, resume)
    if ++replans > maxReplans:
      throw Error('jetstream-spaces: archive re-plan made no progress (resume=… prev=… cycles=…)', { cause: err })
```

The termination bound is the counter alone, because a failure before the first batch keeps `resume` where it was. Snapshot batches are mapped through the space filter (4.4) and shaped (8.3). `snapshot()` reads only sealed data. The unsealed tail is reachable only through the live stream, via `replay()`.

### 6. Replay (`replay()`)

#### 6.1 Parameters

`replay()` uses the same parameters as `snapshot()` (5.1): no `afterSeq` and no cursor means `afterSeq = 0`, a **full backfill from the start of the archive**. It adds `liveTransport` and `onInfo`. The `maxReplans` budget (default 50) and the plan pin are shared across the whole replay.

#### 6.2 Cutover algorithm

```
if aborted: return
keep = beforeSeq !== undefined ? clientFilter(kinds, dids, collections, spaceType) : undefined
pin = {}; replans = 0; resume = afterSeq
loop:
  // archive phase
  lastEmitted = resume
  sealedTip = yield* archiveBatches({ afterSeq: resume, beforeSeq }, pin, replans)
       // tracking lastEmitted = max lastCursor; the inner read is closed if the consumer stops
  if aborted: return
  // live phase
  cutover = max(sealedTip ?? 0, resume, lastEmitted)
  if beforeSeq !== undefined && cutover >= beforeSeq: return            // archive covered it
  lastDelivered = undefined
  try:
    for ev of liveSource(cursor = cutover,
                         dedupFloor = cutover == 0 ? undefined : cutover,
                         server filters = keep ? none : { spaceTypes, collections, dids, kinds }):
      lastDelivered = ev.seq
      if beforeSeq !== undefined && ev.seq > beforeSeq: return
      yield { events: (!keep || keep(ev)) ? [ev] : [], lastCursor: ev.seq }
      if beforeSeq !== undefined && ev.seq >= beforeSeq: return
    return                                      // the transport ended, or aborted
  catch err:
    if !isCursorTooOld(err): throw err
    prev = resume
    resume = max(lastDelivered ?? cutover, cutover)
    if ++replans > maxReplans || resume <= prev:
      throw Error('jetstream-spaces: replay re-plan made no progress (...)', { cause: err })
    // loop: re-read the archive from resume, then reconnect
```

Why there are no gaps or duplicates:

- Live starts at `cutover` with an inclusive cursor, and every seq `<= cutover` is dropped. The archive has delivered everything sealed up to `sealedTip`.
- Live replays any seq `>= cutover` from the server's read log or cold storage.
- With an empty archive (`cutover = 0`) no seq is dropped. Cursor 0 starts at seq 1 (`cursor.go:177-180`).

Live-phase events go through the space filter like any live event. `ArchiveChangedError` applies against `requested = cutover` (section 7).

#### 6.3 CursorTooOld recovery

`isCursorTooOld(err)` is `HandshakeRejectedError.status === 400`, or an `Error` whose message contains `CursorTooOld` (for custom transports that surface the body).

Inside a replay's live phase only the cursor changes between connections, and the filters were just accepted by `planSnapshot`, so a 400 there is taken to mean the archive read outran the live retention window. A genuine bad request still ends the replay, after the anti-spin checks (section 13).

#### 6.4 `beforeSeq` (bounded replay)

`replay(space, { afterSeq: 0, beforeSeq: C })` delivers exactly the events with `seq <= C`, then ends.

- If the sealed tip (capped at `C` by the plan) reaches `C`, the archive phase covers everything and no connection is opened.
- Otherwise the live phase subscribes **without server filters** and applies them on the client, so the event that ends the read (the first with `seq >= C`) arrives as soon as the daemon has one. An event with `seq === C` is delivered (if it matches) and ends the read; an event with `seq > C` ends it without being delivered.
- Empty windows (`beforeSeq <= afterSeq`) return without any request.

### 7. Cursors and `ArchiveChangedError`

```ts
interface CursorStore { load(): Promise<number | undefined>; save(seq: number): Promise<void> }
class MemoryCursorStore implements CursorStore   // in memory; load() → last save, initially undefined
```

The stored value is the seq of the last event whose handling, and all handling before it, completed. Reads only `load()`. Saving is the runner's job (section 10). Live reads use the loaded value as an inclusive wire cursor plus a dedup floor. Archive reads use it as the exclusive `afterSeq`.

`ArchiveChangedError extends Error { name: 'ArchiveChangedError'; expectedSeq: number; receivedSeq: number }`, with message `jetstream-spaces: the archive changed (expected seq >= <expected>, got <received>)`. It is fatal: the iterator or the run rejects. It is raised when:

1. a live event (in `live()`, or in the live phase of `replay()`) has `seq < requested`, where `requested` is the cursor sent on the connection that delivered it; or
2. during one archive read, including its re-plans and CursorTooOld re-reads, a plan page reports a (capped) sealed tip below the tip pinned earlier in that read.

**Soundness** rests on two server facts. On the same data directory a live seq stream never starts below the requested cursor: start is `max(cursor, gap end)`, a future cursor starts at the tip, which is past every seq a client saw, and crash restarts resume past leased seqs (`cursor.go:142-214`; `jetstream/internal/ingest/doc.go:17-33`). A replaced data directory restarts at seq 1 and serves a cursor past its tip from that tip (`cursor.go:165-167`).

Not detected (section 13): a replacement whose history already passed the cursor; a data directory restored from backup; and **`snapshot()` alone** resumed on a shorter replaced archive. In that last case the planner answers an empty plan with a sealed tip below `afterSeq`, which also happens legitimately for a cursor saved from the live tail (`plan.go:154-175,271-282`). `replay()` catches it at its live hand-off.

### 8. Collection filters and typed records

#### 8.1 `CollectionFilter<S>`

```ts
type SpaceCollection<S extends Space> = S['collections'][number]
type SpaceRecordSchema<S> = RecordSchema<LexiconRecordKey, SpaceCollection<S>>
type CollectionFilter<S = Space> =
  | SpaceCollection<S> // an NSID: records checked to be `$type`'d objects (unvalidated)
  | Main<SpaceRecordSchema<S>> // a record schema: records always validated against it
```

- Literal tuples are checked at compile time against the space type's declared `collections`, and every filter is checked at run time (4.5).
- A schema entry registers its schema for validation; there is no way to turn validation off. A string entry registers none. Registration only ever adds a schema for an NSID, never removes one.

#### 8.2 Record conversion and validation

`parseWireRecord(record)`:

- A `Uint8Array` is decoded with `@atproto/lex-cbor` `decode`, then checked with `isLexValue` (`@atproto/lex-data`): `decode` also returns values outside the atproto data model (floats, and integers past 2^53 as `BigInt`) that strict `jsonToLex` rejects.
- Otherwise the value goes through `jsonToLex(record, { strict: true })` (`@atproto/lex-json`), which rejects non-integer numbers and malformed `$link`/`$bytes`.
- Any failure → `MalformedError('record is not valid atproto data', { cause })`.
- The result must be a plain object (`isPlainObject` from `@atproto/lex-data`: prototype `Object.prototype` or `null`) with a non-empty string `$type`, checked at the top level only, since its values were just converted or checked (`isTypedLexMap` would walk the record again), else `MalformedError("record is not a $type'd object (got <type>)")`.

`validateRecord(schema, rkey, value)`:

1. `schema.keySchema.matches(rkey)`, else a `LexValidationError` naming the record key.
2. `schema.safeParse(value)`: on success the parsed value, with defaults applied, replaces the record; on failure its `LexValidationError`.

`toEvent(wireEvent, schemasByNsid)`:

- Events that are not commits, and deletes, need no conversion.
- For puts: `parseWireRecord`; a failure means the event cannot be yielded (section 8.3). If the collection has a schema, `validateRecord`: a failure makes an `InvalidPutCommit` (the converted record, its `validationError`, `valid: false`), a success a `ValidPutCommit` (the parsed record, `valid: true`). Without a schema, the converted record makes an `UnvalidatedCommit` (`valid: undefined`).

#### 8.3 Shaping reads

- Each event is converted (section 8.2).
- A put whose record is not valid atproto data, or not a `$type`'d object, is **skipped** and reported as `onError(new RecordValidationError({ did, collection, rkey, seq, cause }))`, with or without a schema.
- A put whose record fails its schema, or whose key the schema rejects, is **yielded** as an `InvalidPutCommit` carrying its `validationError`; it is not reported.
- Without a schema, a `$type`'d record is yielded in an `UnvalidatedCommit`.

`RecordValidationError extends Error { name; did; collection; rkey; seq }`, with message `record validation failed for <collection> (<did>/<collection>/<rkey> seq=<seq>)`.

#### 8.4 Narrowing helpers

`isCreate(ev, lexicon?)`, `isUpdate(ev, lexicon?)`, `isDelete(ev, lexicon?)`, `isPut(ev, lexicon?)` (create or update).

At run time each checks: `ev.kind === 'commit'`, the operation matches, and, if a lexicon is given (an NSID string, or a record schema bare or in namespace form), that `commit.collection` equals its NSID. They never validate.

At the type level, `NarrowedEvent<E, O, T>` keeps the commit arms whose operation can be `O` and whose collection can overlap `T`. It narrows `collection` to the more specific of the arm's type and `T`, and narrows a `$type`'d lex-map record with lex-schema's `TypedRecord<T, R>` (as `$isTypeOf` does). With no lexicon, only the operation narrows.

### 9. `JetstreamSpacesIndexer`

```ts
new JetstreamSpacesIndexer<S>(space: SpaceSchema<S>, options?: { concurrency?: number /* 16 */ })
  .commit(collection, { put, del })                  // collection: record schema of S
  .space({ deleted, authorRemoved, authorReset })
  .account(handler)
```

#### 9.1 Registration rules

`.commit()`:

- The collection's NSID must be one `S` declares. The parameter type is `SpaceCollectionSchema<S, R>` (`@atproto/lex-space`). At run time an undeclared collection throws `TypeError('jetstream-spaces: <nsid> is not a collection of <space>')`.
- **Both** `put` and `del` must be functions, else `TypeError('jetstream-spaces: .commit(<nsid>) requires a <put|del> handler')`.
- Registering a collection again replaces the earlier registration.

`.space(handlers)`: each of `deleted`, `authorRemoved` and `authorReset` must be a function, else `TypeError('jetstream-spaces: .space() requires a <name> handler')`. Handlers are copied at registration.

`.account(handler)` replaces any earlier account handler.

`assertComplete()` throws `TypeError('jetstream-spaces: the indexer for <space> needs .space() handlers')` or `'... needs an .account() handler'`. `JetstreamSpacesRunner`'s constructor (and so `stream.runner()`) and `run()` call it.

Getters:

- `collections`: the registered NSIDs, in registration order.
- `kinds`: `['commit','sync','scope','account']` when at least one collection is registered, else `['sync','scope','account']`.
- `schema`: the resolved `Space`.
- `concurrency`: the configured value.

#### 9.2 Handler events

`ctx: HandlerContext = { signal: AbortSignal }` is shared by every handler call in a run. It aborts when the run ends for any reason (stream end, error, abort), and also when the caller's signal aborts.

| Handler         | Event                                                                                                                  |
| --------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `put`           | `{ space, did, seq, collection, rkey, rev, uri, operation: 'create'\|'update', cid, record: InferOutput<R> }`          |
| `del` (deleted) | `{ space, did, seq, collection, rkey, rev, uri, reason: 'deleted', operation: 'delete' }`                              |
| `del` (invalid) | `{ space, did, seq, collection, rkey, rev, uri, reason: 'invalid', operation: 'create'\|'update', cid, error: Error }` |
| `deleted`       | `{ space, seq, cause?, lastKnownRev? }` — from `scope` `spaceDeleted`                                                  |
| `authorRemoved` | `{ space, did, seq, cause?, lastKnownRev? }` — from `scope` `repoRemoved` (`did` = `scope.did`)                        |
| `authorReset`   | `{ space, did, seq, rev }` — from `sync` (`rev` = `sync.rev`); replacement records follow as creates                   |
| account handler | `AccountUpdate`: `{ did, active, status?, time?, seq }` — the `account` payload's fields; unscoped                     |

`uri` is a lazy getter, `` `${space}/${did}/${collection}/${rkey}` `` (`at://<authority>/space/<type>/<skey>/<author>/<collection>/<rkey>`), not validated. `cid` is a getter that delegates to the commit's (lazy for the archive).

#### 9.3 Routing

- `account`, `sync` and `scope` go to their handlers.
- A commit for an unregistered collection is acked without any handler call.
- A delete goes to `del` with reason `deleted`.
- A create or update is converted and always validated against its schema (8.2). If it cannot be converted, or fails validation, it goes to `del` with reason `invalid` and the error; otherwise to `put` with the parsed record.

#### 9.4 Scheduling (`run(stream, { ack, signal? })`)

State:

- `inFlight` and a FIFO of slot waiters; the capacity is `max(1, concurrency)`.
- `keyTails: Map<key, Promise>`, the latest pending task per record key, where `key = ${space}/${did}/${collection}/${rkey}` (the ordering key `(space, did, collection, rkey)`).
- `stopped` and `firstError`.

```
settle(evt, err, skipAck=false):
  if err === undefined: if !skipAck: ack(evt)
  else: firstError ??= err (wrapped in Error if needed); stopped = true   // never ack a failure
  release the slot (inFlight--, wake one waiter)

runOne(evt):
  if stopped: settle(evt, undefined, skipAck=true); return
  try r = handler(evt) catch e: settle(evt, e); return
  if r is not thenable: settle(evt, undefined); return     // synchronous fast path
  return r.then(() => settle(evt), e => settle(evt, e))

for batch of stream, for evt of batch.events:
  if stopped || signal?.aborted: break all
  if evt.kind !== 'commit':                         // barrier
    await allSettled(keyTails.values()); if stopped: break all
    inFlight++; await runOne(evt); continue         // runs alone
  await a slot if inFlight >= capacity (then inFlight++); if stopped: release; break all
  dispatch: prev = keyTails[key]
            task = prev ? prev.then(() => runOne(evt)) : runOne(evt)
            if task: keyTails[key] = task; on settle remove it if still the latest
await allSettled(keyTails.values())
if firstError: throw firstError
finally: detach from signal; abort the handler signal
```

Properties:

- Commits of the same record run in arrival order. Different records run concurrently, up to `concurrency`.
- A barrier (sync, scope or account) waits until every earlier handler has settled, runs alone, and only then lets later events start.
- The first handler error stops dispatch. In-flight handlers settle, and events that were queued behind it settle without being acked. The run then rejects with that error.
- An abort stops dispatch at the next event. The run resolves once in-flight handlers settle.

### 10. `JetstreamSpacesRunner` and cursor tracking

#### 10.1 Runner

`stream.runner(indexer)` returns `new JetstreamSpacesRunner(stream, indexer)`. The constructor calls `indexer.assertComplete()`.

| Mode                | Source                                                                                        | Options                                                                                    |
| ------------------- | --------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------ |
| `live(options)`     | the live batch stream (4.1) with `collections = indexer.collections`, `kinds = indexer.kinds` | `RunnerLiveOptions { cursor?, signal?, onError?, onInfo?, liveTransport? }`                |
| `snapshot(options)` | the snapshot batch stream (5.7), same filters                                                 | `RunnerSnapshotOptions { cursor?, signal?, afterSeq?, beforeSeq?, onError?, maxReplans? }` |
| `replay(options)`   | the replay batch stream (6.2), same filters                                                   | `RunnerReplayOptions` = snapshot options + `onInfo?`, `liveTransport?`                     |

Each mode runs:

```
ts = trackedStream(source, options.cursor)
try   await indexer.run(ts.stream, { ack: ts.ack, signal: options.signal })
finally await ts.flush()              // also on handler error and on abort
```

Each mode resolves when the source ends (snapshot), when `beforeSeq` is reached (bounded replay), or after `signal` aborts and in-flight handlers settle. It rejects with the first handler error, or with a fatal read error, after the flush. Delivery is at least once, so handlers must be idempotent.

#### 10.2 Watermark algorithm

`CommitTracker(store?)`:

- `tracked` is an ascending list of registered seqs, `done` a set, and `mark` (initially undefined) the highest seq whose every tracked predecessor is done.
- `track(seq)` appends.
- `done(seq)` adds `seq` to `done`, then pops from the front of `tracked` while its head is done, setting `mark` to each popped seq, and schedules a save.
- A save is never scheduled while `mark` is undefined, so a run that completes nothing never overwrites a stored cursor.
- Saving is coalesced: at most one `store.save()` is in flight. Its loop saves the current `mark` and repeats until the saved value equals `mark`.
- `flush()` schedules a save if needed and awaits the in-flight one.

`trackedStream(source, store?)` wraps the source:

```
last = 0
for batch of source:
  for e of batch.events: tracker.track(e.seq); last = e.seq
  if batch.lastCursor > last:                 // the source dropped events past the last kept one
    last = batch.lastCursor; tracker.track(last); tracker.done(last)
  yield batch
ack(evt)  = tracker.done(evt.seq)
flush()   = tracker.flush()
```

Seqs are registered **before** the consumer sees the batch. A dropped tail counts as done once everything before it is done, so the saved cursor moves past events of other space types and past rows the client filtered out. Events of a batch that was never dispatched (after an abort or error) stay tracked and un-acked, so the watermark holds below them.

When the cursor loads and saves:

- **Load**: once per read, at its first pull, after the abort check. For live this happens before connecting; for the archive, before planning.
- **Save**: asynchronously after each watermark advance, coalesced. The final flush runs after the run settles.

### 11. Public API

**Exports** (re-exported from the package index):

```ts
class JetstreamSpacesStream {
  constructor(service: string | JetstreamSpacesStream.Options) // TypeError unless http(s) URL
  readonly service: string
  live<S, const C extends readonly CollectionFilter<S>[] = readonly []>(
    space: SpaceSchema<S>,
    options?: JetstreamSpacesStream.LiveOptions<C>
  ): AsyncGenerator<SpaceEvent<S, C>>
  snapshot<S, C>(
    space: SpaceSchema<S>,
    options?: JetstreamSpacesStream.SnapshotOptions<C>
  ): AsyncGenerator<SpaceEvent<S, C>>
  replay<S, C>(
    space: SpaceSchema<S>,
    options?: JetstreamSpacesStream.ReplayOptions<C>
  ): AsyncGenerator<SpaceEvent<S, C>>
  runner<S>(indexer: JetstreamSpacesIndexer<S>): JetstreamSpacesRunner<S>
}
export declare namespace JetstreamSpacesStream {
  export type Options = {
    service: string // the daemon's private root, e.g. http://127.0.0.1:3002
    fetch?: typeof fetch // archive requests; default global fetch
    retry?: RetryPolicy // archive downloads; defaults in 5.3
    snapshotBufferBytes?: number // default 64 MiB, split half/half head/prefetch
    blockConcurrency?: number // default 4
    compress?: boolean // live frames: zstd with the daemon's dictionary; default true
  }

  // shared by LiveOptions / SnapshotOptions / ReplayOptions (not exported by name)
  interface ReadOptions<C> {
    collections?: C
    dids?: DidString[]
    kinds?: Kind[]
    cursor?: CursorStore // load only
    signal?: AbortSignal // ends the iterator normally
    onError?: (err: Error) => void // malformed/error frames, re-planned DownloadErrors, RecordValidationErrors
  }

  export interface LiveOptions<C> extends ReadOptions<C> {
    onInfo?: (info: { name: string; message?: string }) => void
    liveTransport?: LiveTransport // default websocketLiveTransport()
  }
  export interface SnapshotOptions<C> extends ReadOptions<C> {
    afterSeq?: number // exclusive; wins over cursor
    beforeSeq?: number // inclusive
    maxReplans?: number // default 50
  }
  export interface ReplayOptions<C> extends SnapshotOptions<C> {
    onInfo?: (info: { name: string; message?: string }) => void
    liveTransport?: LiveTransport // default websocketLiveTransport()
  }
}
```

Other exports:

- **Indexer and runner**: `JetstreamSpacesIndexer` (§9) with types `JetstreamSpacesIndexerOptions`, `HandlerContext`, `CommitHandlers<S, R, V>` (`put` and `del` required), `SpaceHandlers<S>`, `PutEvent<S, R, V>`, `DelEvent<S, R>`, `SpaceDeletedEvent<S>`, `AuthorRemovedEvent<S>`, `AuthorResetEvent<S>` and `AccountUpdate` (the account handler's event, distinct from the stream's `AccountEvent`). `JetstreamSpacesRunner<S>` (§10) with `RunnerLiveOptions`, `RunnerSnapshotOptions` and `RunnerReplayOptions`.
- **Cursors and helpers**: `CursorStore`, `MemoryCursorStore`; `isCreate`, `isUpdate`, `isDelete`, `isPut`, `EventLexicon`, `NarrowedEvent`.
- **Transport**: `websocketLiveTransport(options?)`, `liveShouldReconnect(error)`, `LiveTransport`, and `WebsocketLiveTransportOptions` (ws-client `WebSocketOptions<'binary'>` minus `signal`/`dataMode`/`idleTimeoutMs`, plus `idleTimeoutMs?: number | false`; the transport sets each read's data mode, section 4.6).
- **Errors** (§12), including `DictionaryFetchError`.
- **Types** (section 3): `Kind`, `EventBase`, `CommitEvent`, `SyncEvent`, `ScopeEvent`, `AccountEvent`, `CommitOperation`, `DeleteCommit`, `PutCommit`, `ValidPutCommit`, `InvalidPutCommit`, `TypedCommit`, `UnvalidatedCommit`, `Sync`, `AccountStatus`, `ScopeCause`, `Scope`, `TypedEvent`, `UnvalidatedEvent`, `SpaceEvent`; and `CollectionFilter`, `SpaceCollection`, `BlockRange`, `PlanEntry`, `RetryInfo`, `RetryPolicy` and `RetryTarget`.

Not offered: wire records in what reads yield (every record is converted to atproto data; the runner's batch streams carry wire records and are runner plumbing, even when visible); `apiKey` (the endpoint is unauthenticated); wire validation (the daemon is trusted); namespace wildcards in `collections`; timestamp cursors; an `identity` kind.

### 12. Errors

| Error                                           | Shape                                                                                 | Thrown or reported when                                                                                                                                                                                                                                                                               | Fatal?                                     |
| ----------------------------------------------- | ------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------ |
| `TypeError`                                     | —                                                                                     | `new JetstreamSpacesStream` with an unparsable or non-http(s) service; an undeclared collection or wildcard filter (synchronously at the call); `collections` with `kinds` lacking `commit` (first pull); indexer registration and completeness (§9.1)                                                | yes                                        |
| `RangeError`                                    | —                                                                                     | filter limits; cursor outside `[0, 1e15)`; invalid `afterSeq`/`beforeSeq`; `snapshotBufferBytes <= 0`; `blockConcurrency` not a positive integer; `idleTimeoutMs <= 0`                                                                                                                                | yes                                        |
| `MalformedError`                                | `extends Error`, name `MalformedError`                                                | live: an undecodable frame → `onError`, the frame is skipped. Archive: undecodable segment, block, zstd frame or row, or an unknown plan entry mode → thrown. A fetched dictionary that is not a zstd structured dictionary → thrown. Records: the `cause` of a `RecordValidationError` (section 8.3) | live frames no; archive and dictionary yes |
| `XrpcSubscriptionError`                         | `extends LexError` (`error` code, `message`)                                          | an error frame (`ConsumerTooSlow`, `InternalError`) → `onError`; the connection is redialed                                                                                                                                                                                                           | no                                         |
| `ArchiveChangedError`                           | `{ expectedSeq, receivedSeq }`                                                        | §7                                                                                                                                                                                                                                                                                                    | yes                                        |
| `RecordValidationError`                         | `{ did, collection, rkey, seq, cause }`                                               | a put skipped because its record is not valid atproto data or not a `$type`'d object (§8.3) → `onError`. A record failing its schema is not an error here: it is yielded as an `InvalidPutCommit`                                                                                                     | no                                         |
| `DownloadError`                                 | `{ entry?: PlanEntry, status?: number, cause? }`                                      | a segment or block download failed after retries → `onError`, then a re-plan                                                                                                                                                                                                                          | no, until `maxReplans` is exceeded         |
| `DictionaryFetchError`                          | `{ status?: number, cause? }`                                                         | the dictionary fetch before a dial failed permanently, or kept failing past the `retry` policy's `maxAttempts` (§2.2, Compression)                                                                                                                                                                    | yes                                        |
| `Error` (plain)                                 | message prefix `jetstream-spaces:`                                                    | planSnapshot made no progress; archive or replay re-plan budget exhausted (`cause` = the last error)                                                                                                                                                                                                  | yes                                        |
| `HandshakeRejectedError` (`@atproto/ws-client`) | `{ status, headers }`                                                                 | live upgrade refused with 4xx (in `replay()`, 400 is CursorTooOld first, §6.3)                                                                                                                                                                                                                        | yes                                        |
| `XrpcFailure` (`@atproto/lex-client`)           | `XrpcResponseError` (`status`, `error`), `XrpcFetchError`, `XrpcInvalidResponseError` | planSnapshot failure (thrown); the `cause` of a `DownloadError` or a `DictionaryFetchError`                                                                                                                                                                                                           | planSnapshot: yes                          |

All fatal errors reject the iterator, or the runner, after everything already yielded. An abort never rejects: reads return normally once `signal.aborted`.

### 13. Known limits

- **Bounded replay can wait.** With `beforeSeq` past the sealed tip, the read ends at the first live event with `seq >= beforeSeq`. If the events at and past `beforeSeq` are hidden (a deactivated author, `visibility.go:48-55`) and nothing newer is written, it waits until something is.
- **400 read as CursorTooOld.** The WebSocket client exposes the refused upgrade's status, not its body, so inside `replay()` every 400 is treated as CursorTooOld and re-read. A genuine bad request fails only once `resume` stops advancing, or after `maxReplans`.
- **Dictionary change during a dial.** If the daemon changes dictionaries between the client's fetch and its upgrade (an upgrade racing a reconnect), the upgrade is refused with 400 `UnknownZstdDictionary`. `replay()` re-plans and its next dial refetches; a `live()` read fails with `HandshakeRejectedError(400)`.
- **Prefetch outlives `break`.** When a consumer stops an archive read with `break` rather than aborting, prefetched downloads (up to 1 segment and `blockConcurrency` blocks) run to completion before the generator returns. Aborting the signal cancels them.
- **`snapshot()` is blind to a replaced archive** when resuming from a cursor past the new archive's sealed tip (§7).
- **planSnapshot is not retried**: one transient planSnapshot failure ends the read.
- **First connection gap.** A `live()` read without a cursor that reconnects before receiving any event resubscribes at the tip, so events written in between are missed. Durable consumers use `replay()` with a cursor.
- **Experimental zstd API.** Archive reads and compressed live frames rely on `zlib.zstdDecompressSync` (dictionaries since Node 22.19.0 and 24.6.0), which Node still marks experimental.
- **No checksums.** The daemon is trusted: segment checksums, format headers, and plan structure are not verified beyond what decoding requires.

### 14. Acceptance tests

An implementation is accepted when automated tests demonstrate every behavior below. Framework, file layout and helper names are free. Each criterion names the section of this part that specifies it.

#### 14.1 Harness capabilities required

- **Lexicon fixtures**: a record type with a `tid` key and a bounded text field (e.g. `com.example.note`, `text` at most 20 characters), a second declared record type, an undeclared one, and two space types (one declaring both records, one declaring only the first).
- **Scripted live transport**: a `LiveTransport` that replays scripted sessions, one per call of the URL function (each a list of text or binary frames, or an error ending the stream), and records every URL it was given. Frame builders for each payload kind, info and error frames (§2.2).
- **Real WebSocket server**: a minimal `subscribeEvents` server that can close cleanly, refuse an upgrade with a status, and record request URLs.
- **The daemon's dictionary**: the zstd dictionary the daemon serves (structured, with its ID in the header), to compress test frames.
- **Archive writers**: an encoder for format 1 and format 2 blocks, zstd framing, and sealed segment files (header, length-prefixed blocks, block index), per §5.4; row builders shaped as the daemon writes rows (create, update, resync, delete, sync, scope, account).
- **Fake archive**: a `fetch` that records planSnapshot bodies and every URL, answers plan pages in order (or as a function of the request), serves blocks and segments (with an ETag), and fails chosen requests.
- **Go fixture** (skipped when Go is unavailable): a program built from this repository that runs the daemon's own archive runtime with tiny segments, writes a known history, and can append live events on command (§14.10).

#### 14.2 Live reads (§2.2, §4)

- **S1** The URL is `ws(s)://<service origin>/xrpc/network.bsky.jetstream.spaces.subscribeEvents` with one parameter per `collections`, `dids` and `kinds` value, and one `spaceTypes` parameter, the read's space type (none in a bounded replay's live phase, which subscribes unfiltered); without a cursor there is no `cursor` parameter. No request, live or archive, carries `protocolVersion`.
- **S2** Each reconnect sends the highest delivered seq as the (inclusive) cursor, and the overlap is dropped: sessions yielding seqs 1-2, then 2-3, then 3 deliver `[1, 2, 3]` with cursors `[none, 2, 3]`.
- **S3** A stored cursor is sent as is, and the event at that seq is not delivered again.
- **S4** Events of another space type, and commits without a space, are dropped; scope events of another type are dropped; same-type sync and scope events and every account event pass. `space` is a `SpaceRef` whose `spaceType` narrows to the space type, and a `repoRemoved` scope narrows to one with `did`.
- **S5** With a record schema filter, a record failing the schema (a too-long text) or with a key the schema rejects (not a TID) is yielded as an `InvalidPutCommit` with a `LexValidationError`, and nothing is reported; a record that is not a `$type`'d object (with or without a schema) is skipped and reported to `onError` as a `RecordValidationError` carrying its seq; valid records are typed by the schema (`ValidPutCommit`). Without a schema, a `$type`'d record is yielded unvalidated.
- **S6** Records are converted to atproto data: `{ $link }` becomes a `Cid`, `{ $bytes }` a `Uint8Array`, and a blob stays a plain `{ $type: 'blob', ref, mimeType, size }` object whose `ref` is a `Cid`.
- **S7** An undeclared collection (schema or NSID string) and a namespace wildcard throw `TypeError` synchronously at the call, and do not compile; `collections` with a `kinds` list lacking `commit` is rejected.
- **S8** An event below the cursor of the connection that delivered it fails the read with `ArchiveChangedError { expectedSeq, receivedSeq }` (e.g. a stored cursor 500 receiving 3; a reconnect at 11 receiving 1).
- **S9** An info frame reaches `onInfo` and moves no cursor; malformed frames and error frames reach `onError` (`MalformedError`, `XrpcSubscriptionError`) without ending the read.
- **S10** Aborting `signal` ends the read normally; a cursor at or above 1e15 is a `RangeError`.
- **S11** `liveShouldReconnect`: 400 and 404 refusals are final, 503 is retried, closes 1000 and 1006 are retried, 1002 is final, an error outside ws-client's taxonomy is final.
- **S12** Idle detection is off by default; `idleTimeoutMs: 0` is a `RangeError`.
- **S13** Against a real server: a clean 1000 close is redialed with the next cursor and the read continues without loss; a 503 is retried; a 400 ends the read with `HandshakeRejectedError` (`status` 400) after the retries before it.

#### 14.3 Compression (§2.2, Compression)

- **S14** One dictionary request per dial, without query parameters; after the first, each carries `If-None-Match` and a 304 reuses the dictionary.
- **S15** Each URL carries `zstdDictionary=<id>`, the ID read from the dictionary's header; binary frames compressed with it decode to the same events as text frames.
- **S16** After a dictionary change between connections, a frame still compressed with the previous dictionary decodes, and nothing is reported.
- **S17** A binary frame no dictionary decodes is reported (`MalformedError`) and skipped; a compressed error frame is reported as `XrpcSubscriptionError`.
- **S18** `compress: false` makes no dictionary request, sends no `zstdDictionary`, and reads text frames (the WebSocket in text mode); a compressed read uses binary mode.
- **S19** A transient dictionary failure (e.g. 503 with `Retry-After: 0`) is retried within the dial, and `onRetry` sees `target: { kind: 'dictionary' }`; a permanent one (e.g. 404) fails the read with `DictionaryFetchError` (`status` 404) before any dial.
- **S20** A buffer that is not a structured dictionary is rejected (`MalformedError`).

#### 14.4 Archive format (§5.4, §5.5)

- **S21** Format 2 blocks decode: space dictionary, scope rows, 16-bit record key lengths (e.g. a 300-byte key). Format 1 blocks decode, and a scope row in a format 1 block is rejected. Empty blocks of both formats decode to no rows.
- **S22** Malformed format 2 blocks are rejected: a version other than 2, a non-zero reserved field, a dictionary larger than `n + 1` or whose entry 0 is not empty, a trailing byte.
- **S23** Rows a selector rejects are skipped by length, and the decoder still reports the window's last seq.
- **S24** A zstd frame inflating past its cap is rejected (`decompressed block exceeds size cap`); an invalid frame is rejected (`invalid zstd frame`).
- **S25** Sealed headers of format 1 and 2 are accepted; format 3 and an active (zero-checksum) segment are rejected; the block index decodes.
- **S26** Streaming a segment yields the same frames whatever the chunk boundaries (e.g. chunks of 1, 7, 300 bytes and whole); a truncated segment is rejected.
- **S27** Rows become events like the live encoder renders them: `create`, `update`, resync as `create`, `delete`; a lazy `cid` equal to the DAG-CBOR CID of the payload (e.g. `cidForLex`); `time` from `indexedAt`, else `witnessedAt`, with six fractional digits; sync, account and scope payloads decoded; an account without `active` rejected.

#### 14.5 Snapshots and downloads (§2.3, §2.4, §5)

- **S28** Plans are requested by `POST` with a JSON body (the non-empty filters only) and no query string; later pages send `afterSeq` = the previous `plannedThroughSeq` and `beforeSeq` = the pinned sealed tip. `getBlock` queries are exactly `segment` and `blockIndex`.
- **S29** The archive is filtered on the client by space type, `dids`, `kinds` and `collections` (a planned block can contain rows outside the filters).
- **S30** A plan entry in `segment` mode is read with `getSegment`.
- **S31** A snapshot resumes after the stored cursor, pruning rows of a block straddling it; `afterSeq` wins over the cursor; `beforeSeq` bounds the read; an empty window (`beforeSeq <= afterSeq`) makes no request.
- **S32** A transient download failure re-plans from the last delivered seq without duplicates, reporting a `DownloadError` with its plan entry to `onError`.
- **S33** A sealed tip that moves backwards within a read fails it with `ArchiveChangedError`; aborting ends it normally.
- **S34** Planning: an empty archive ends at once; a page whose tip is below `afterSeq` is accepted (nothing planned); a page that makes no progress fails the read.
- **S35** Downloads run in plan order, with at most one segment and `blockConcurrency` blocks in flight (one at a time when it is 1; anything but a positive integer is a `RangeError` before any request); a failure surfaces at its position after the frames before it; an unknown plan mode is rejected; stopping a read early lets the prefetched downloads settle before it returns.
- **S36** `getBlock` retries a network failure and a 503 (`onRetry` attempts 1 and 2) and fails at once on 404; `getSegment` resumes a broken body with `Range: bytes=<n>-` and `If-Range: <etag>` and splices exactly; a 200 to a resume request fails the download.

#### 14.6 Replay (§6)

- **S37** Without a cursor, `replay()` reads the whole archive, then follows the live tail from the cutover seq, with the server filters, and nothing is lost or duplicated.
- **S38** A cursor past the sealed tip goes straight to the live tail from that cursor.
- **S39** An event below the cutover in the live phase fails the read with `ArchiveChangedError`.
- **S40** A 400 in the live phase (read as `CursorTooOld`) re-reads the archive from the last delivered seq and reconnects.
- **S41** A bounded replay that the archive covers opens no connection; one past the sealed tip subscribes without server filters, filters on the client, and ends at `beforeSeq`.

#### 14.7 Indexer (§9)

- **S42** Registration: `put` and `del` are required, and so are the three `.space()` handlers; an undeclared collection is a `TypeError`; `runner()` without `.space()` or `.account()` is a `TypeError`; handler events are typed by space type and record schema.
- **S43** Routing, with exact event objects including `uri`: a put to `put`, a delete to `del` (`reason: 'deleted'`), a sync to `authorReset`, `repoRemoved` to `authorRemoved`, `spaceDeleted` to `deleted`, an account to the account handler; each event acknowledged.
- **S44** A record failing its schema, its key, conversion (a float) or lacking `$type` reaches `del` with `reason: 'invalid'` and the error, from JSON and from DAG-CBOR alike (validation cannot be turned off); a commit of an unregistered collection is acknowledged without a call.
- **S45** Ordering: commits of the same record run in order; other records (another space, another author) run concurrently, up to the concurrency limit; sync, scope and account events wait for everything before them and run alone (e.g. `put, put, sync, put, account, put` keeps that order around the barriers).
- **S46** The first handler error stops dispatch, is not acknowledged, and rejects the run once in-flight handlers settle; a fatal read error aborts the handler signal and rejects the run, also only once in-flight handlers settle; an abort stops dispatch and aborts the handler signal.

#### 14.8 Runner and cursors (§7, §10)

- **S47** A runner requests the registered collections and the four kinds, resumes from the stored cursor, and saves the seq of the last contiguously completed event.
- **S48** The saved cursor moves past events the client dropped (another space type) once everything before them completed.
- **S49** The cursor is flushed when a handler fails (saving the last completed seq before it) and when the run is aborted (after in-flight handlers settle); nothing is saved when nothing completed; concurrent saves are coalesced.
- **S50** `MemoryCursorStore` returns the last saved seq, initially `undefined`.

#### 14.9 Runner modes (§10)

- **S51** A snapshot runner saves past a row of another space type and requests the four kinds; a replay runner resumes from its cursor through the archive into the live tail.

#### 14.10 Interop with the daemon's code (Go fixture; skipped without Go)

The fixture runs the daemon's archive runtime (`archive.New`, `jetstream/archive/archive.go:87`) on a temporary data directory and `127.0.0.1:0`, with four events per block and a one-byte segment target so every full block seals (`jetstream/internal/ingest/writer.go:655-673`), and an upstream that only hands it the steady-state sink. It writes this sealed history, one transaction per row (records as DAG-CBOR `com.example.note` with text; spaces A, B, C of `com.example.board` and one `com.example.forum` space; authors alice, bob, carol):

| Label          | Row                                                         |
| -------------- | ----------------------------------------------------------- |
| `n1`           | create note in A by alice, text "first"                     |
| `n2`           | create in A by bob, "second"                                |
| `forum`        | create in the forum space by alice                          |
| `n1-update`    | update `n1`, "first, edited"                                |
| `sync`         | sync in B for alice                                         |
| `resync`       | resync create in B by alice, "replacement"                  |
| `c1`           | create in C by bob (purged by the daemon once C is deleted) |
| `n2-invalid`   | update `n2` with `text: 42`                                 |
| `repoRemoved`  | scope B, alice, cause `catalogueWithdrawn`, `lastKnownRev`  |
| `account`      | carol, `active: false`, `status: "takendown"`               |
| `spaceDeleted` | scope C, cause `authenticatedAuthority`                     |
| `n2-delete`    | delete `n2`                                                 |

On command it appends a live batch smaller than a block: `n4` (create in A by alice, "live"), `account-live` (alice, `active: true`), `forum-live` (create in the forum space). It reports the root URL, each label's seq and the sealed tip once planSnapshot reaches it.

- **S52** The sealed tip is the seq of `n2-delete`.
- **S53** A snapshot with the note schema yields, in order: `n1`, `n2`, `n1-update` (record `{ $type, text: "first, edited" }`, `cid` starting `bafyrei`, `time` with six fractional digits), `sync` (B, alice, rev), `resync`, `repoRemoved` (`did`, `cause`, `lastKnownRev`), `account` (carol, inactive, `takendown`), `spaceDeleted` (C), `n2-delete`; `n2-invalid` (update, A, bob) is yielded between `resync` and `repoRemoved` as an `InvalidPutCommit` carrying a `LexValidationError`; `forum` and the purged `c1` never appear; nothing is reported to `onError`.
- **S54** A snapshot filtered by the note NSID only (no schema) yields `n1, n2, n1-update, resync, n2-invalid, n2-delete`, records converted from DAG-CBOR and not validated (`n2-invalid` has `text: 42`).
- **S55** A block fetched directly with `getBlock` decodes to `n1`, `n2`, `forum`, `n1-update` with their spaces.
- **S56** The daemon serves its dictionary, and a default `live()` from cursor 0 dials with that dictionary's ID and decodes the compressed first event (`n1`).
- **S57** A replay bounded to `(repoRemoved, n2-delete]` yields `account`, `spaceDeleted`, `n2-delete`.
- **S58** With readers started before the live batch is written: `live()` from a stored cursor of 500 fails with `ArchiveChangedError { expectedSeq: 500, receivedSeq: seq(n4) }`; `replay()` with the note schema and no cursor yields the sealed history then `n4` and `account-live`; a replay after `n2-delete` bounded at `forum-live` yields `n4` and `account-live` and ends, without `forum-live` (another space type); `live()` from the seq of `n2-delete` yields `n4`, `account-live`; a replay bounded to `(spaceDeleted, n2-delete + 1]` yields `n2-delete`, `n4` and ends; a runner replay calls `put n1`, `put n2`, `put n1-update`, `authorReset(B, alice)`, `put resync`, `del n2-invalid (invalid)`, `authorRemoved(B, alice, catalogueWithdrawn)`, the account handler (carol), `deleted(C)`, `del n2-delete (deleted)`, `put n4`, the account handler (alice), in that order, and saves the cursor at `account-live`. Stop conditions test event content (alice's account event), not labels, since events can arrive before the live batch's seqs are known.

## Platform

Node.js 22.19 or newer, only. There is no browser or other-runtime build:

- the control connection needs an `Authorization` header on the WebSocket upgrade, which browsers cannot send;
- the archive must never be exposed to browsers (app guide §9);
- archive blocks and compressed live frames need zstd (`zlib.zstdDecompressSync`, with dictionaries since Node 22.19.0 and 24.6.0, experimental).

The code imports Node built-ins directly where it needs them (see [Package](#package)).

## Follow-ups

- **Exact replaced-archive detection**: store `getStatus.archiveId` next to the cursor and check it on every (re)connect, as the app guide §11 recommends.
- **Consent identifier**: a documented consent identifier on `OAuthSession` (`@atproto/oauth-client`), replacing the read of `session.server.dpopKey.bareJwk`.
- **Refused upgrade bodies**: `@atproto/ws-client` exposing a refused upgrade's body would let `replay()` tell `CursorTooOld` from other 400s.
- **Generated lexicon strictness**: drop `tsconfig.lexicons.json` once `@atproto/lex` output compiles under `exactOptionalPropertyTypes` (optional properties typed `p?: T` against `l.optional()`'s `T | undefined`, e.g. `formatVersion` in `planSnapshot`'s segment entries).
- **Streaming XRPC responses**: once `xrpc()` from `@atproto/lex-client` can stream a binary response (and resume it with `Range`), fetch `getSegment` with it too.
- **`getStatus`**: a typed reader for the daemon's progress and readiness endpoint.
- **Repository docs**: they still describe a `@bsky/jetstream` `mode: "spaces"` for TypeScript consumers (issue #14).
