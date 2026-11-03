# Build an app with space-sync

This guide explains how to connect an app to the space-sync daemon in this checkout. It targets the draft Spaces APIs, not ordinary public repository indexing. Your PDS and space authority must support those APIs.

For a first walkthrough, read [how space-sync fits into your app](HOW_SPACE_SYNC_FITS.md). It follows trailfeed through activities, cross-space cheers, permissions, and deployment, with sequence diagrams. This guide covers the broader integration rules. The [draft design RFD](RFD_SPACE_SYNC_DESIGN.md) records the architecture and its history.

This checkout uses STAR-lite repo snapshots and response authentication with a shared secret. Each writer must publish a dedicated P-256 `#atproto_kem` key. The key declaration must use `Multikey`, its full DID URL, and the writer DID as its controller. Repo commits contain their data digest, not embedded signatures or response secrets. Use PDS and authority services that support this protocol version.

The example app hosts boards with the space type `com.example.board`. Its users write `com.example.note` records. The app keeps a database for its UI and uses space-sync to maintain that database from verified records.

The [app WebSocket protocol](APP_WEBSOCKET_PROTOCOL.md) defines the app connection. The [README](../README.md#run) explains daemon startup. Read the [Spaces proposal](https://github.com/bluesky-social/proposals/tree/main/0016-permissioned-data) for the underlying protocol.

## Go integration with appclient

Read the [app WebSocket protocol](APP_WEBSOCKET_PROTOCOL.md) for the exact wire format and connection rules. There are no app-side HTTP catalogue or authorization routes.

Go apps can import `github.com/bluesky-social/space-sync/appclient`. The package supplies catalogue pagination, authorization responses, and a reconnecting WebSocket client. Keep OAuth sessions, grant selection, and access policy in your app.

The public [`protocol`](../protocol) package holds the shared Go protocol structs, envelopes, `Error`, method and error codes, and connection limits and constants used by both the daemon and app client. Use [`appclient`](../appclient) for app-side convenience; it does not replace the language-independent wire contract. Backend policy errors such as `appclient.ErrNoEligibleGrant` remain backend signals. Errors returned by `NotifySpaceAvailable` use `*protocol.Error`; inspect its `Code`, for example `protocol.CodeUnavailable`.

In your startup function, create the adapter and run it with your application context:

```go
// Import github.com/bluesky-social/space-sync/appclient.
appClient, err := appclient.New(appclient.Config{
	SyncURL:      "http://127.0.0.1:3002",
	BrokerSecret: brokerSecret,
	Backend:      backend,
})
if err != nil {
	return err
}
// Run blocks until cancellation. Start it alongside your projection consumer.
return appClient.Run(ctx)
```

Use your application's task group to run `Run` alongside the projection consumer and HTTP server. Cancel the shared context during shutdown. Do not register public or private appclient HTTP routes.

The backend implements two methods:

```go
ListManagedSpaces(context.Context) ([]syntax.SpaceRef, error)
Authorize(context.Context, appclient.AuthorizationRequest, func(appclient.Authorization) error) error
```

`ListManagedSpaces` returns a consistent snapshot. The package sorts a copy, validates references, and creates a revision and page cursors. The backend does not supply a notification identity.

Select a saved grant for the requested managed space and honor `ExcludeGrantIDs`. Obtain a fresh delegation after checking actual whole-space read scope. Include a fresh `ClientAttestation` for a confidential OAuth client.

Before responding, recheck grant generation, scope, and catalogue membership under your policy guard. This guard prevents logout or a local access change from racing the response. Call the response function exactly once while holding the guard, then return its error. The response function serializes and writes before returning. Do not retain it or start asynchronous work after the final policy decision.

Return `ErrSpaceNotManaged`, `ErrNoEligibleGrant`, `ErrInsufficientScope`, or `ErrUnavailable` for those protocol failures. The package hides other failures behind `InternalServerError`. Keep OAuth tokens, private client keys, and sessions in the app.

After committing a new space, call `appClient.NotifySpaceAvailable(ctx, space)`. This sends a request over the current connection. A disconnected app receives `Unavailable`. Failure does not undo the catalogue commit. Periodic reconciliation recovers missed hints.

`SyncURL` is the daemon's shared private root for app control, the archive, and the event stream. Use localhost or a supported literal private address. The control client appends `/app` and converts HTTP to WebSocket. It does not use environment proxies or follow redirects. Read the protocol specification before choosing remote addresses or TLS.

Trailfeed's [control adapter](../demo/trailfeed/sync.go) and [startup code](../demo/trailfeed/main.go) show how to connect the client to OAuth and SQLite. The sections below explain the app-owned rules that remain necessary when using the package.


## 1. Divide the work between the app and daemon

A PDS is a user's Personal Data Server. A space authority controls admission to a space.

A projection is the app's local, queryable copy of records. Backfill copies existing records before live synchronization. The catalogue lists the app's registered spaces.

A blob contains image or attachment bytes. The record that uses a blob stores its reference. The daemon archives records but does not archive blob bytes.

A grant is a user's current OAuth consent and session. A delegation is a short-lived token for credential exchange.

The app owns:

- User login, OAuth consent, saved sessions, refresh, and logout.
- Its catalogue of managed spaces and normal user access policy.
- A delegation provider over the authenticated WebSocket.
- Its projection, UI updates, viewer authorization, and protected images.

The daemon owns:

- Space credential acquisition through the app's provider.
- Authority discovery, writer inventories, backfill, and notification registration.
- Signed reads, record verification, retained archive data, and account lifecycle handling.
- A private Jetstream endpoint for archive replay and live updates.
- Direct signed authority callbacks on a separate public notification listener.

```text
User <---- OAuth ----> App <---- OAuth ----> User's PDS
                       ^                       |
                       | fresh delegation      |
                       |                       |
                    space-sync <----> Space authority and writer PDSes
                       |
                       | private Jetstream protocol 2
                       v
                App projection ----> Viewer-authorized UI

Space authority -- signed notification ----------------> space-sync
Public account Jetstream ------------------------------> space-sync
```

The daemon does not need a dedicated reader account or an account password. It does not store user OAuth sessions or app client keys. Do not give it OAuth access tokens, refresh tokens, or DPoP private keys.

Backend synchronization permission does not authorize a browser to read every archived space. The app must enforce viewer access on every serving path. Keep the aggregate archive private.

## 2. Choose identifiers and space policy

A DID is a stable account or service identifier. A space reference identifies its authority, type, and key. A record address also includes its author, collection, and record key.

Use the full scoped address as the projection key:

```text
Space:
at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/self

Record:
at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/self/did:plc:bbbbbbbbbbbbbbbbbbbbbbbb/com.example.note/note-1

Database key:
(space, authorDid, collection, rkey)
```

Do not key records by their author and record path alone. The same author can use that path in multiple spaces. A space authority is not necessarily the record's author.

Keep these app identities separate:

| Identity | Example | Role |
| --- | --- | --- |
| OAuth client ID | `https://boards.example/oauth-client-metadata.json` | Identifies the app that receives user consent |
| Managing-app service | `did:web:boards.example#board-policy` | Receives access-policy requests when the space uses a managing-app policy |
| Notification service | `did:web:sync-notify.boards.example#space-sync` | Derived from the daemon's public origin for callbacks |

Set `--public-origin https://sync-notify.boards.example` or `SPACE_SYNC_PUBLIC_ORIGIN` to the daemon's advertised HTTPS origin. Use a DNS hostname, not an IP address. Do not include credentials, a path, a query, or a fragment. Port 443 and a trailing root slash are accepted. Nondefault ports are not supported by the current DID resolver.

The daemon derives `did:web:sync-notify.boards.example#space-sync` and serves its DID document at `https://sync-notify.boards.example/.well-known/did.json`. The document advertises the same public origin as its `AtprotoSpaceService` endpoint. No static DID document or separate notification service configuration is needed.

For a separate daemon origin, route its root to `--notification-listen` through an HTTPS reverse proxy. Keep the app's public URL unchanged. To share the app origin, set the daemon's public origin to that URL. Route `/.well-known/did.json` and both notification paths to the daemon, and route UI paths to the app. The daemon serves its own DID document, so do not use a hostname whose DID document needs other app services.

Do not expose the shared private listener for app control and archive access. The DID document and signed callbacks must not require interactive login.

For a public OAuth client, use a compatible space with `appAccess` set to `com.atproto.simplespace.defs#open`. This permits the client profile, not public access to the data. The space's user read and write policies still apply.

If you use Simplespace managing-app policies, implement `com.atproto.simplespace.checkUserAccess`. Authenticate the authority's service request before evaluating user access. Keep normal owner, membership, follower, or write rules independent of synchronization.

## 3. Keep durable OAuth grants

The app uses its OAuth SDK to obtain a delegation from the granting user's PDS. Keep that session in durable storage. Do not depend on a currently open browser.

Request whole-space `read` access for each space type that your app synchronizes. For this example, a direct scope is:

```text
atproto space:com.example.board?authority=*&skey=self&action=read
```

Request write and space-creation permissions separately when your app needs them. `read_self` is not enough for the daemon. One eligible reader can authorize synchronization of the whole space, including other authors' records.

Inspect the scopes that the authorization server actually grants. Do not infer access from the scope that your login request asked for. Resolve `authority=self` against the granting user's DID.

If you use included permission sets, resolve their granted include values with the SDK's scope APIs. Unknown or unverifiable includes must not count as read permission. Collection restrictions on writes do not automatically restrict whole-space reads.

One possible durable model is:

| Data | Fields | Purpose |
| --- | --- | --- |
| Current grant | `did`, `grantId`, `version`, SDK session data | Stores consent and refreshable credentials |
| Managed space | `spaceUri`, app ownership metadata | Defines the daemon's allowed catalogue |
| Reader candidate | `spaceUri`, `did`, selection order | Records users with observed read access |
| Projection checkpoint | `source`, `cursor` | Binds projection progress to its archive |
| Author visibility | `did`, active state, lifecycle sequence, recovery state | Hides contributions and controls historical recovery |

Keep browser session cookies separate from saved grants. Cookie expiry does not necessarily end a grant. Background synchronization can continue without a browser cookie until consent or the session ends.

Use an opaque `grantId` for one consent instance. Preserve it across ordinary token refresh and process restart. Replace it after new consent, and advance an internal version when granted scope changes.

Bind SDK operations to the captured grant ID and version. Conditional reads, saves, and deletes must reject stale operations. An old refresh must not overwrite a replacement login or restore a logged-out session.

Invalidate the local grant before waiting for remote logout work. Discard delegations from in-flight work after logout or replacement. Do not promise immediate upstream revocation of every issued credential.

Start with one OAuth runtime for a shared session store. Before adding app replicas, coordinate refresh and conditional grant writes across processes. A process-local singleton does not coordinate multiple replicas.

## 4. Implement the managed-space catalogue

Handle the daemon's `listManagedSpaces` request over the authenticated WebSocket. The catalogue is the source of membership. The daemon does not discover every user's space itself.

```json
{"id":"1","method":"listManagedSpaces","params":{"limit":1000}}
```

```json
{"id":"1","result":{"spaces":["at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/self"],"revision":"catalogue-42"}}
```

The result has no `service` field. The daemon owns the fixed notification identity.

Support limits from 1 through 1000, with a default of 100. Return an opaque `cursor` only when another page exists. Keep one revision across all pages. Sort references strictly across the entire result without duplicates. Change the revision when membership changes. Reject stale or invalid cursors with `InvalidRequest` so the daemon restarts pagination.

After successful upstream creation, commit the space to your catalogue. Then send `notifySpaceAvailable` over the same WebSocket:

```json
{"id":"1","method":"notifySpaceAvailable","params":{"space":"at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/self"}}
```

```json
{"id":"1","result":{}}
```

The two directions have independent request IDs. The hint cannot enroll an uncatalogued space. Failure does not undo the commit, and periodic reconciliation recovers missed hints.


Do not remove catalogue entries because a grant expires or a provider request fails. Those failures do not prove space deletion. Treat an uncatalogued space as unknown until your app explicitly registers it.

## 5. Implement the authorization provider

Handle `getAuthorization` over the same authenticated WebSocket. The handshake uses the broker secret. It is separate from user OAuth tokens and authority signatures.

```json
{"id":"2","method":"getAuthorization","params":{"space":"at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/self","excludeGrantIds":["previously-tried-grant"]}}
```

```json
{"id":"2","result":{"space":"at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/self","delegationToken":"<fresh delegation JWT>","grantId":"<opaque consent identifier>"}}
```

Require a DID authority in `space` and exact catalogue membership. Accept at most eight excluded grant IDs, with at most 256 characters per ID. Authenticate the WebSocket upgrade before handling any application request. Browser cookies and forwarded IP headers do not authenticate the connection.


Do not let the daemon choose a user DID, PDS URL, or arbitrary signing input. Select the user and upstream targets from the app's saved grants. The broker does not turn the provider into a general signing or fetch service.

A conservative candidate policy is:

1. Try the space owner when its current grant is eligible and not excluded.
2. Select known readers through a per-space index.
3. Rotate reader selection so stale candidates cannot starve other readers.

Record reader candidates after normal, successful access decisions. Remove a hint after an observed denial, and join candidates to current grants during selection. A hint is not membership proof, and a candidate does not need to own any records.

Do not scan every saved OAuth session or discover every follower for each request. This policy can return `NoEligibleGrant` despite an unobserved follower being signed in. Document that availability boundary for your users.

For the selected candidate, the provider must:

1. Capture its current grant ID and internal version.
2. Restore the generation-bound SDK session without a browser cookie.
3. Make sure that the actual granted scope covers the requested space.
4. Call `com.atproto.space.getDelegationToken` with that space.
5. Read the PDS response's `token` field as the returned `delegationToken`.
6. Make sure that scope, grant generation, and exact catalogue membership remain valid.
7. Construct the response without another asynchronous gap after the final decision.

Generate a fresh delegation on every attempt, including retries after an uncertain failure. Delegation tokens must be nonempty UTF-8 with at most 8192 bytes. Grant IDs must be nonempty UTF-8 with at most 256 Unicode code points. Optional client attestations must be UTF-8 with at most 8192 bytes. Never cache or replay delegation responses.

Do not exchange the delegation inside this provider. The daemon generates its own bound key and calls `com.atproto.space.getSpaceCredential`. It also handles credential replacement and signed protected reads.

Keep total provider work below the 12-second transport deadline. Propagate cancellation to upstream work. Authorization parameters cannot exceed 16 KiB, and results cannot exceed 64 KiB. The whole WebSocket message cannot exceed 4 MiB.

Return a string error in the response envelope:

```json
{"id":"2","error":"NoEligibleGrant"}
```

Use `InvalidRequest` for invalid parameters, `SpaceNotManaged` for a valid unmanaged space, and `NoEligibleGrant` when no unexcluded grant is usable. Use `InsufficientScope` for grants without whole-space read scope. Return `Unavailable` for temporary upstream failures without deleting consent. Hide internal failures behind `InternalServerError`. Never include backend messages or secrets.


An exclusion applies only to this acquisition attempt. Do not permanently disable that grant or deny it for other spaces. The authority still makes the final membership decision when it exchanges the delegation.

Public clients omit `clientAttestation`. Confidential clients publish their public signing keys in their OAuth metadata and include a fresh attestation for the space authority. Trailfeed's [OAuth client modes](../demo/trailfeed/README.md#oauth-client-modes) show how to select either mode. Keep the private signing key in the host app. Do not send it to space-sync.

Do not switch profiles just to run space-sync. The authorization server controls session lifetimes, and user revocation still ends access. Do not promise indefinite synchronization from a saved grant.

## 6. Receive authority notifications directly

The daemon exposes `com.atproto.space.notifyWrite` and `com.atproto.space.notifySpaceDeleted` on its separate public listener. Authorities discover its public HTTPS root through the origin-derived notification DID service. The app does not receive, authenticate, or forward these callbacks.

Configure an HTTPS reverse proxy from that origin to `--notification-listen`. Expose `GET /.well-known/did.json` and the two POST callback routes. Keep archive, status, and `/app` on the shared private listener.

The daemon bounds and parses each notification, verifies the service JWT signature, and checks its issuer against the space authority. It checks `aud` against `did:web:<hostname>#space-sync`, derived from `--public-origin`. It also checks `lxm` against the called method and checks token validity times. It retains the existing space membership and deletion safeguards.

Do not replace authority signatures with the broker secret. Keep Lexicon byte encoding intact. For example, `notifyWrite` encodes `data` as `{"$bytes":"..."}`, not a plain base64 string. An app enrollment hint is not an authority notification or proof of membership.


## 7. Consume the private archive into a projection

Use a client that supports Spaces protocol 2, format 2, and scope events. The [Go client](../third_party/jetstream/doc.go) in this checkout supports them. The `@bsky/jetstream` TypeScript client supports them when you construct it with `mode: "spaces"`.

Do not assume that every release with the same package name has Spaces support. Use a compatible revision and make protocol incompatibility explicit. A public Jetstream client is not enough for this archive. In Spaces mode the TypeScript client checks the server's capabilities and version headers, and fails with `ProtocolError` instead of falling back.

The archive serves all managed spaces and has no space filter. Route scoped events by their `space` field. Keep the original `did` as the author, not the authority.

A fold applies one stream event to local state. Use sequential raw replay for an authoritative projection. Typed record filtering can hide an invalid replacement record and leave an old valid value visible.

Parse raw puts inside your fold. If a replacement is invalid for your app, remove its old projected value. Do not leave the previous valid value visible.

This read-only TypeScript program prints event addresses with a compatible client. It does not write a projection or save a cursor. It also does not log protected record contents.

```ts
import { Jetstream } from "@bsky/jetstream";

const endpoint = process.env.SPACE_SYNC_URL ?? "http://127.0.0.1:3002";
const controller = new AbortController();
process.once("SIGINT", () => controller.abort());
process.once("SIGTERM", () => controller.abort());

try {
  const events = new Jetstream({ service: endpoint, mode: "spaces" }).replay({
    afterSeq: 0,
    collections: ["com.example.note"],
    kinds: ["commit", "identity", "account", "sync", "scope"],
    raw: true,
    signal: controller.signal,
  });
  for await (const event of events) {
    console.log(JSON.stringify({
      seq: event.seq,
      kind: event.kind,
      space: event.space,
      did: event.did,
      collection: event.kind === "commit" ? event.commit.collection : undefined,
      rkey: event.kind === "commit" ? event.commit.rkey : undefined,
    }));
  }
} catch (error) {
  if (!controller.signal.aborted) throw error;
}
```

A stream cursor records progress in one archive. It is not a catalogue cursor or a cursor from a public account feed. For a durable consumer, start from its committed stream cursor instead of zero.

Bind that cursor to the source archive, and process events in order. Commit each fold and its cursor in the same database transaction. Reject a cursor paired with a different source.

Use the full scoped key from section 2. Make repeated puts and deletes safe to apply again. A crash can replay content under a higher sequence even when its CID, the content identifier, is unchanged.

Apply lifecycle events as well as records:

| Event | Projection effect |
| --- | --- |
| Scoped commit create or update | Replace that scoped record, or remove its previous value if the new value is invalid |
| Scoped commit delete | Remove that scoped record |
| Scoped `sync` | Reset only that `(space, authorDid)` before its replacement records arrive |
| Scope `repoRemoved` | Remove that author from that space, not from other spaces |
| Scope `spaceDeleted` | Remove that space and its catalogue metadata |
| Unscoped account with `active: false`, `status: "deleted"` | Purge the author's contributions across spaces |
| Unscoped inactive, non-deleted account | Hide the author's contributions without treating the account as deleted |
| Unscoped account reactivation | Recover historical state before releasing visibility |
| Identity | Update identity metadata without treating it as deletion |

Do not turn a scoped lifecycle envelope into a global author action. Collection filters must retain the lifecycle events that affect those records. Do not subscribe only to commits.

Keep the projection writer separate from OAuth mutations. Send `com.atproto.space.createRecord`, `putRecord`, and `deleteRecord` through the authenticated user's PDS. Let committed stream events update the projection and notify the UI after the local transaction commits.

Retry temporary source outages without advancing the committed cursor. Stop and report malformed protocol or local persistence failures. Do not disguise corruption as an endlessly retryable outage.

## 8. Recover visibility without losing private data

The archive retains canonical data while an author is deactivated. Canonical data is the retained source data, not its filtered serving view. Reactivation can expose old records at their original sequence numbers.

A consumer that starts while an author is inactive can miss those records. Its normal cursor can advance beyond them. A later active account event alone cannot restore that missing history.

A visibility fence blocks serving until recovery succeeds. A shadow is a disposable projection used during recovery. Persist author visibility and a recovery state.

Apply visibility to every contributing author, including moderation and position authors. Apply it to protected blob access too. Keep the fence until the author's recovery succeeds.

One safe recovery design is:

1. Keep the reactivated author hidden and capture the serving cursor C.
2. Capture only recovering author generations whose lifecycle sequence is at or below C.
3. Build a disposable shadow from sequence zero through C without holding a database write transaction across network work.
4. Observe newer account fences durably while keeping any normal-stream backlog bounded.
5. Replace only captured authors that remain active at the same captured generation.
6. Fold the ordered queued events above C and commit their cursor atomically.
7. Resume normal consumption and notify affected viewers.

Leave other authors' canonical rows and blob references untouched. They can deactivate while replay is in progress. A partial shadow must not discard their latest records or cached image bytes.

If a persisted generation is ahead of C, keep its fence and consume normally until the cursor reaches it. Do not repeatedly start an empty recovery. Reevaluate recovery eligibility after committed events.

If recovery fails, discard the shadow and retain the committed projection and its fences. Preserve catalogue metadata except for authoritative lifecycle changes. Do not replace user sessions, grants, or identity data with a projection snapshot.

Use durable deferred cleanup for dereferenced blob files. Keep files that surviving canonical rows or an active shadow still need. Retry cleanup after publication and at startup, even when no new stream event arrives.

The archive delivers events at least once. Its live tail can expose an ordinary write before archive durability. Handle a crash followed by a duplicate at a new sequence without duplicating visible data or skipping a reset.

## 9. Serve viewers and protected blobs

The aggregate projection is backend data, not an authorization decision. Apply the normal space policy to board pages, API reads, event subscriptions, and images. Never expose the archive directly as a browser endpoint.

The daemon archives record bytes, not blob bytes. For missing protected images, obtain a viewer-authorized space credential and fetch through the viewer's access path. Keep that path separate from the backend delegation provider.

Before returning cached or fetched bytes, make sure that a live record still references the CID. Make sure that author visibility still permits serving it. After asynchronous work, repeat the applicable grant and reference decisions before publishing the response.

Use the requested space and author for the reference decision. Do not use a global CID-only lookup to authorize cached bytes. A cache hit does not prove viewer access.

Suspension and deactivation are not confirmed deletion. Keep the canonical state that your lifecycle and recovery rules require. Delete unreferenced files only when no surviving reference or recovery state protects them.

## 10. Start the app and daemon

Use Go 1.27.2 for this checkout. Use a compatible OAuth SDK and Spaces services for the app. For the archive TypeScript example, use Node.js 22.15 or newer with the compatible Jetstream package.

Choose new data paths for a new installation. After deployment, retain the app projection and matching archive across restarts. Do not attach an old cursor to a new archive sequence history or delete existing data to perform an installation.

Create the broker file once on a trusted host:

```sh
(umask 077; test -e .spacesync-broker-token || openssl rand -hex 32 > .spacesync-broker-token)
export SPACE_SYNC_BROKER_TOKEN_FILE="$PWD/.spacesync-broker-token"
export SPACE_SYNC_PUBLIC_JETSTREAM_URL=https://jetstream.us-east.bsky.network/
```

Configure the app to use the same trimmed secret bytes and `SyncURL: "http://127.0.0.1:3002"` for both app control and archive access. The secret must be a nonempty ASCII token whose bytes range from 33 through 126 inclusive. The daemon reads its secret file once at startup and rejects invalid secrets.

Start the daemon with its public origin. Configure the HTTPS proxy for its DID document and callbacks before registering notifications:

```sh
go run ./cmd/space-sync \
  --notification-listen :3004 \
  --public-origin https://sync-notify.boards.example \
  --listen 127.0.0.1:3002 \
  --broker-token-file "$SPACE_SYNC_BROKER_TOKEN_FILE" \
  --data-dir ./data/space-sync-example
```

The public account stream supplies account lifecycle events, not private space records. The daemon uses the app's provider for protected reads. Do not configure a daemon account password or `--pds` login.

Keep default backfill enabled when the UI needs existing records. `--relay-only` registers for notifications but omits historical backfill. Its first notified write starts that writer's retained history, not every writer's current state.

Start the app's `Run` loop with the same shared secret. It reconnects if the daemon is not yet available. Use a root URL without credentials, paths, queries, or fragments for the app connection. Plain HTTP supports localhost and literal private or link-local addresses under the shared private-network policy. Do not use a public hostname or public address for this connection.

Separate containers do not share loopback. Use a supported literal private address between containers. Keep the public notification root separate from the shared private root for app control and archive access.

The WebSocket client does not follow redirects or use environment proxies. Publish only the notification listener through an HTTPS reverse proxy. For local HTTP upstream fixtures, use the explicit development-only `--allow-loopback-upstreams` flag.

Protect the broker file and saved OAuth sessions. Do not log secrets, delegations, attestations, tokens, callback query parameters, or private keys. Coordinate rotation and restart both processes after changing their secrets. A file change does not replace an in-memory secret. Never commit the broker file.


## 11. Report progress and test failure paths

Read `GET /xrpc/network.bsky.spacesync.getStatus` on the private daemon. Paginate with `limit` and the returned opaque `cursor` to inspect all sources. `knownSpaces` and `completedSpaces` are totals, not page counts.

Keep these signals separate:

| Signal | Meaning |
| --- | --- |
| `archiveId` | Durable identity of this archive, available after source startup |
| Source `complete` | Default: the daemon backfilled current state. Relay-only: it registered for notifications. Deleted spaces also count as complete. |
| Source `initialImportThrough`, `initialImportToken` | A durable current-state import fence and its runtime/enrollment generation; absent for relay-only registration |
| Source `authorization` | Current credential acquisition state or refusal |
| Source `credentialExpiresAt` | Expiry of a credential that is still held |
| Account `connected`, `receivedCursor`, `appliedCursor` | Public account connection and processing progress |
| Account `replayGapAt` | A gap that required present-status reconciliation |
| App projection cursor, committed coverage, and error | The app consumer's local progress and failure state |

Keep account cursors as strings when reading status. Do not infer current access from completed backfill. A saved credential can remain usable until expiry after a later acquisition fails.

For a TypeScript consumer, pass `progress: true` to `live()`, `snapshot()`, `replay()`, or a Spaces runner. The stream then yields `{ kind: "progress", throughSeq, caughtUp }` items in order, and raw batch streams carry them as `batch.progress`. Commit preceding record changes before saving `throughSeq` as the inclusive cursor. `JetstreamRunner` with `new LexIndexer({ mode: "spaces" })` does this for you. Sealed archive progress never sets `caughtUp`. Only the live server sets it, and it does not prove complete source coverage or valid authorization. Do not label those states as one healthy flag.

For a Go consumer, request `jetstream.WithProgress()` and process `Batch.Progress()` in iterator order. A progress-only batch can contain no records. Its `LastCursor()` is zero, so do not use that value as its coverage. Commit preceding record changes before saving the inclusive progress cursor. The typed client exposes the same methods.

`Batch.CaughtUp()` identifies coverage through a finite live-edge target captured when that live subscription started. Sealed-page progress does not set it. A connected socket or a sampled client statistic does not prove that active records reached the app. A skipped download, decode, or delivery failure prevents further coverage certification for that iterator run.

To unlock an initially empty view, bind the app's checkpoint to `archiveId`. Read the exact space's current `initialImportToken` and `initialImportThrough`. Wait until the app commits coverage through that fence and commits a live caught-up statement. A present cursor of `"0"` is valid proof for an empty archive. An absent field is not proof. Clear saved readiness after app restart and recheck the daemon's current generation.

The first import of each space forces archive data to disk before it reports ready. During this flush, a shared lock delays other source updates. This keeps the completion proof ordered with deletion and enrollment. A slow disk can therefore delay updates for other spaces.

Keep the editor locked during failed imports, unfinished replay recovery, or inactive account visibility. The fence describes a completed import, not current viewer permission or every later write. Continue to authorize blob downloads with the signed-in user's credential. Do not expose the app-wide status response to browsers.


Before deployment, exercise these cases:

1. Refuse missing or incorrect broker credentials during the WebSocket upgrade.
2. Reject unmanaged spaces and malformed provider inputs.
3. Obtain fresh delegations without browser cookies and honor acquisition-local exclusions.
4. Exercise refresh, replacement consent, scope narrowing, logout, and stale save/delete races.
5. End the owner's grant and continue through an eligible known reader.
6. End all eligible grants and retain data while authorization becomes unavailable.
7. Backfill an existing record and project a signed live callback sent directly to the daemon.
8. Restart the app and daemon without losing grants, data, or cursor progress.
9. Replay duplicate writes/deletes and interrupted reset replacements without cross-space damage.
10. Deactivate an author and make sure that all contribution and blob effects disappear.
11. Start a fresh projection while inactive, then reactivate without another authored write.
12. Exercise deactivation during paused recovery without losing canonical state or cached bytes.
13. Apply confirmed account deletion and signed space deletion without confusing them with authorization failure.

Use controlled OAuth, PDS, and authority fixtures with the real archive for repeatable integration tests. Exercise the actual WebSocket and callback listeners, not only copied-message mocks. Keep performance tests separate from correctness scenarios.

## Reference implementations

The [trailfeed demo](../demo/trailfeed/README.md) shows the current Go integration. Its [control adapter](../demo/trailfeed/sync.go) connects saved OAuth grants to `appclient`, and its [consumer](../demo/trailfeed/projection.go) maintains the activity projection. Treat its product policies as examples, not protocol requirements. The [app WebSocket protocol](APP_WEBSOCKET_PROTOCOL.md) specifies the contract for other languages, while the [Go runtime](../spacesync) and [Jetstream protocol documentation](../third_party/jetstream/docs/README.md) describe archive behavior.

Keep grant generations, scoped projection keys, viewer access checks, and recovery fences in any implementation. A transport change does not replace these application policies.
