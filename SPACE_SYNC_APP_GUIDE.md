# Build an app with space-sync

This guide explains how to connect an app to the space-sync daemon in this checkout. It targets the draft Spaces APIs, not ordinary public repository indexing. Your PDS and space authority must support those APIs.

This checkout uses STAR-lite repo snapshots and response authentication with a shared secret. Each writer must publish a dedicated P-256 `#atproto_kem` key. The key declaration must use `Multikey`, its full DID URL, and the writer DID as its controller. Repo commits contain their data digest, not embedded signatures or response secrets. Use PDS and authority services that support this protocol version.

The example app hosts boards with the space type `com.example.board`. Its users write `com.example.note` records. The app keeps a database for its UI and uses space-sync to maintain that database from verified records.

The host interfaces are defined in the [space-sync lexicons](lexicons/network/bsky/spacesync). The [README](README.md#run) explains daemon startup. Read the [Spaces proposal](https://github.com/bluesky-social/proposals/tree/main/0016-permissioned-data) for the underlying protocol.

## Go integration with appserver

Go apps can import `github.com/bluesky-social/space-sync/appserver` instead of implementing the host HTTP protocol themselves. The package provides catalogue pagination, broker authentication, authorization responses, signed notification checks, and notification forwarding. It also sends new-space hints to the private daemon. It does not open listeners or start background work.

Keep your existing OAuth implementation and database. Supply an `appserver.Backend` to connect them to the handlers. Your app still owns record writes, stream consumption, recovery, viewer access, and protected blobs. The [demo adapters](demo/privatefeed/sync.go) show this boundary with SQLite and Indigo OAuth.

The [scratchpad demo](demo/scratchpad/README.md) is a smaller owner-only app. It stores text in a protected blob and builds its record view only from space-sync. Its [readiness code](demo/scratchpad/readiness.go) shows how to distinguish a confirmed empty note from an unfinished import.

In your startup function, use your daemon URL, notification service identity, and shared broker secret. In the example below, `backend` is your app adapter. `publicMux` and `privateMux` are your existing HTTP routers, each created with `http.NewServeMux()`.

```go
import "github.com/bluesky-social/space-sync/appserver"

syncServer, err := appserver.New(appserver.Config{
	SyncURL:             syncURL,
	NotificationService: notificationService,
	BrokerSecret:        brokerSecret,
	Backend:             backend,
})
if err != nil {
	return err
}
if err := syncServer.RegisterPublic(publicMux); err != nil {
	return err
}
if err := syncServer.RegisterPrivate(privateMux); err != nil {
	return err
}
```

The public router receives the two signed authority notification methods. The private router serves `listManagedSpaces` and `getAuthorization`. Catalogue requests have no built-in authentication. Keep the private router on a trusted listener or enforce equivalent access restrictions at your proxy.

Both registration methods return an error if a route conflicts with an existing registration. If either method fails, discard the affected router and stop startup. Earlier routes can remain registered because `http.ServeMux` cannot undo registration. The methods only add routes. They do not open listeners or enforce network access restrictions.

The error names the registration method and route and explains the conflict. Check for repeated registration calls or conflicting app routes.

The backend implements three methods:

```go
ListManagedSpaces(context.Context) ([]syntax.SpaceRef, error)
IsKnownSpace(context.Context, syntax.SpaceRef) (bool, error)
Authorize(context.Context, appserver.AuthorizationRequest, func(appserver.Authorization) error) error
```

`ListManagedSpaces` returns a consistent snapshot of current managed spaces. The package sorts a copy, checks the references, and creates a revision and page cursors. It does not change the returned slice. `IsKnownSpace` also accepts retained deletion markers so that repeated signed deletion notifications can reach the daemon.

One adapter can embed your store to supply the catalogue methods and forward `Authorize` to your app's OAuth logic. Both Go demos use this pattern. The store does not need to own OAuth or the policy guard.

Select a saved grant for the requested managed space and honor `ExcludeGrantIDs`. Check the actual granted read scope and obtain a fresh delegation. Before you respond, check the current grant generation, scope, and catalogue membership again. Include a fresh `ClientAttestation` when your OAuth client is confidential.

Call the response function exactly once, in the same call, while holding your policy guard. A policy guard prevents logout or a local access change from racing the response. The package builds and writes the response before that function returns. Do not retain the function or start asynchronous work between the final checks and the response. Return its error as the final action, as the demo's `authorizeSync` does.

Return `ErrSpaceNotManaged`, `ErrNoEligibleGrant`, `ErrInsufficientScope`, or `ErrUnavailable` from `appserver` for the corresponding protocol failure. The package hides other errors behind HTTP 500. Keep OAuth tokens, private client keys, and sessions in the app. An `appserver.Authorization` contains only the delegation, grant ID, and optional client attestation.

After you commit a new space to your catalogue, call `syncServer.NotifySpaceAvailable(ctx, space)`. A failed hint does not undo that commit. The method returns the failure without retrying, and the daemon's periodic checks recover missed hints. The app's normal stream consumer still receives record and lifecycle updates from the daemon.

`SyncURL` must name a private root URL. Plain HTTP requires loopback. The default HTTP client ignores environment proxies, checks resolved addresses, and rejects redirects. You can supply your existing identity directory and HTTP client through `Directory` and `HTTPClient`. A supplied client is copied and still cannot follow redirects, but its transport remains your responsibility.

The sections below describe the full protocol and the app-owned rules that still apply when you use this package.

## 1. Divide the work between the app and daemon

A PDS is a user's Personal Data Server. A space authority controls admission to a space.

A projection is the app's local, queryable copy of records. Backfill copies existing records before live synchronization. The catalogue lists the app's registered spaces.

A blob contains image or attachment bytes. The record that uses a blob stores its reference. The daemon archives records but does not archive blob bytes.

A grant is a user's current OAuth consent and session. A delegation is a short-lived token for credential exchange.

The app owns:

- User login, OAuth consent, saved sessions, refresh, and logout.
- Its catalogue of managed spaces and normal user access policy.
- A delegation provider and public notification relay.
- Its projection, UI updates, viewer authorization, and protected images.

The daemon owns:

- Space credential acquisition through the app's provider.
- Authority discovery, writer inventories, backfill, and notification registration.
- Signed reads, record verification, retained archive data, and account lifecycle handling.
- A private Jetstream endpoint for archive replay and live updates.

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

Space authority -- signed notification --> App relay --> space-sync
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
| Notification service | `did:web:boards.example#space-sync` | Receives authority notifications for the daemon |

The service fragments are app choices. They are not user accounts or broker credentials. Publish the notification identity in the app's DID document:

```json
{
  "@context": ["https://www.w3.org/ns/did/v1"],
  "id": "did:web:boards.example",
  "service": [
    {
      "id": "did:web:boards.example#board-policy",
      "type": "AtprotoSpaceService",
      "serviceEndpoint": "https://boards.example"
    },
    {
      "id": "did:web:boards.example#space-sync",
      "type": "AtprotoSpaceService",
      "serviceEndpoint": "https://boards.example"
    }
  ]
}
```

The authority resolves the notification service to a public app endpoint. Do not advertise the daemon's private listener as that endpoint. Your public endpoint must accept protocol callbacks without an interactive login challenge.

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

Implement `GET /xrpc/network.bsky.spacesync.listManagedSpaces` on the app root that the daemon will use. This catalogue is the daemon's source of space membership. The daemon does not discover every user's space on its own.

A response contains:

```json
{
  "service": "did:web:boards.example#space-sync",
  "spaces": [
    "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/self"
  ],
  "revision": "catalogue-42"
}
```

A catalogue cursor continues the same catalogue revision. Support `limit` from 1 through 1000, with a default of 100. Return an opaque `cursor` only when another page exists, and keep the revision and service identity identical across pages.

Order space references strictly across the whole result, not just within each page. Change the revision when catalogue membership changes. If a cursor is stale or invalid, return HTTP 400 so the daemon restarts pagination.

Return one JSON object within the daemon's 4 MiB page limit. Send `Cache-Control: no-store`. The schema permits `service: null`, but configure a notification service for authority callbacks.

The catalogue protocol has no built-in credential. If the route is public, its metadata is public too. Restrict exposure through your listener or network design when necessary.

After successful upstream space creation, commit the space to the local catalogue. Then send a best-effort hint to the daemon:

```http
POST /xrpc/network.bsky.spacesync.notifySpaceAvailable
Content-Type: application/json

{"space":"at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/self"}
```

Send the hint to the private daemon, not the public app. Hint failure does not undo the catalogue commit. Periodic reconciliation recovers missed hints, and the hint cannot enroll an uncatalogued space.

Do not remove catalogue entries because a grant expires or a provider request fails. Those failures do not prove space deletion. Treat an uncatalogued space as unknown until your app explicitly registers it.

## 5. Implement the authorization provider

Implement `POST /xrpc/network.bsky.spacesync.getAuthorization` on the same private app root as the catalogue. The broker secret authenticates the daemon to this provider. It is separate from user OAuth tokens and authority signatures.

The request is:

```http
POST /xrpc/network.bsky.spacesync.getAuthorization
Authorization: Bearer <broker-secret>
Content-Type: application/json

{
  "space": "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/self",
  "excludeGrantIds": ["previously-tried-grant"]
}
```

The response is:

```json
{
  "space": "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/self",
  "delegationToken": "<fresh delegation JWT>",
  "grantId": "<opaque consent identifier>"
}
```

Authenticate before parsing the body or querying candidates. Compare the secret in constant time. Browser cookies and forwarded IP headers do not authenticate the daemon.

Limit the body to 16 KiB and one JSON object. Require a DID authority in `space` and exact membership in this instance's catalogue. Accept at most eight excluded grant IDs, with at most 256 characters per ID.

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

Generate a fresh delegation on every attempt, including retries after an uncertain failure. Keep delegation tokens within 8192 characters and grant IDs within 256 characters. Send `Cache-Control: no-store` on success and failure.

Do not exchange the delegation inside this provider. The daemon generates its own bound key and calls `com.atproto.space.getSpaceCredential`. It also handles credential replacement and signed protected reads.

Keep total provider work below the daemon's 15-second request deadline. Propagate cancellation to upstream work. The daemon accepts provider responses up to 64 KiB.

Return standard XRPC JSON errors, such as `{"error":"NoEligibleGrant"}`:

| Condition | Response |
| --- | --- |
| Missing or incorrect broker secret | HTTP 401 `AuthenticationRequired` |
| Invalid request | HTTP 400 `InvalidRequest` |
| Valid space outside the catalogue | HTTP 400 `SpaceNotManaged` |
| No usable, unexcluded grant | HTTP 400 `NoEligibleGrant` |
| Candidate grants lack whole-space read scope | HTTP 400 `InsufficientScope` |
| Temporary PDS, authorization server, or transport failure | HTTP 503, without deleting consent |
| Local storage or internal failure | Sanitized HTTP 500 |

An exclusion applies only to this acquisition attempt. Do not permanently disable that grant or deny it for other spaces. The authority still makes the final membership decision when it exchanges the delegation.

Public clients omit `clientAttestation`. Confidential clients publish their public signing keys in their OAuth metadata and include a fresh attestation for the space authority. The [demo's OAuth client modes](demo/privatefeed/README.md#oauth-client-modes) show how to select either mode. Keep the private signing key in the host app. Do not send it to space-sync.

Do not switch profiles just to run space-sync. The authorization server controls session lifetimes, and user revocation still ends access. Do not promise indefinite synchronization from a saved grant.

## 6. Relay authority notifications

Expose `com.atproto.space.notifyWrite` and `com.atproto.space.notifySpaceDeleted` at the public notification service root. Authorities discover that root through the DID document. The app forwards admitted requests to the private daemon.

For every notification, the app must:

1. Bound the request body and parse the expected Lexicon shape.
2. Authenticate the service JWT signature using the issuer's DID key.
3. Make sure that the issuer matches the space authority.
4. Make sure that `aud` matches the notification service identity.
5. Make sure that `lxm` matches the called method and that the token is valid in time.
6. Forward the original body and authorization header without redirects.

A decoded JWT claim is not authentication. Use the service-auth library rather than trusting an unverified `aud` or `iss`. The daemon independently authenticates the forwarded notification.

Keep Lexicon byte encoding intact. For example, the JSON `data` field in `notifyWrite` uses a `{"$bytes":"..."}` value. It is not a plain base64 string.

Do not replace an authority signature with the broker secret or a new app signature. Do not return success when forwarding fails. Keep enrolment hints separate from authority write and deletion notifications.

## 7. Consume the private archive into a projection

Use a client that supports Spaces protocol 2, format 2, and scope events. The [Go client](third_party/jetstream/doc.go) in this checkout supports them. Bulletin also vendors a compatible `@bsky/jetstream` client.

Do not assume that every release with the same package name has Spaces support. Use a compatible revision and make protocol incompatibility explicit. A legacy public Jetstream client is not enough for this archive.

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
  const events = new Jetstream(endpoint).replay({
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

Use Go 1.26.6 or newer for this checkout. Use a compatible OAuth SDK and Spaces services for the app. For the TypeScript example, use Node.js 22.15 or newer with the compatible Jetstream package.

Choose new data paths for a new installation. After deployment, retain the app projection and matching archive across restarts. Do not attach an old cursor to a new archive sequence history or delete existing data to perform an installation.

Create the broker file once on a trusted host:

```sh
(umask 077; test -e .spacesync-broker-token || openssl rand -hex 32 > .spacesync-broker-token)
export SPACE_SYNC_BROKER_TOKEN_FILE="$PWD/.spacesync-broker-token"
export SPACE_SYNC_PUBLIC_JETSTREAM_URL=https://jetstream.us-east.bsky.network/
```

Configure the provider to accept the same secret bytes. Bulletin uses `SPACE_SYNC_BROKER_TOKEN_FILE` for its provider too. The daemon trims and reads its file once at startup, and rejects a missing, unreadable, or empty file.

Start the app first. From this Indigo checkout, start the daemon:

```sh
go run ./cmd/space-sync \
  --app-url http://127.0.0.1:3000 \
  --listen 127.0.0.1:3002 \
  --broker-token-file "$SPACE_SYNC_BROKER_TOKEN_FILE" \
  --data-dir ./data/space-sync-example
```

The public account stream supplies account lifecycle events, not private space records. The daemon uses the app's provider for protected reads. Do not configure a daemon account password or `--pds` login.

Keep default backfill enabled when the UI needs existing records. `--relay-only` registers for notifications but omits historical backfill. Its first notified write starts that writer's retained history, not every writer's current state.

Use root integration URLs without credentials, paths, queries, or fragments. Plain HTTP for `--app-url` requires localhost or a literal loopback address. Other supported private or link-local IP addresses require HTTPS with a valid certificate for that IP.

Separate containers do not share loopback. Co-locate the processes or configure supported private addresses. Keep the app's public notification URL separate from these private integration URLs.

The daemon does not follow provider redirects or use environment proxies for broker requests. Do not add a public daemon tunnel to solve app callback discovery. For local HTTP upstream fixtures, use the explicit development-only `--allow-loopback-upstreams` flag.

Protect the broker file and saved OAuth sessions from other users. Do not log broker secrets, delegations, attestations, tokens, callback query parameters, or private keys. Coordinate secret rotation with the provider and restart the daemon after changing its file.

If the provider loads its secret at startup, restart the app too. Changing a file alone does not replace an in-memory secret. Never commit the broker file to source control.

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

A TypeScript `onCaughtUp` callback marks sealed archive cutover for that sweep. It does not prove live connection readiness, active-segment consumption, complete source coverage, or valid authorization. Do not label those states as one healthy flag.

For a Go consumer, request `jetstream.WithProgress()` and process `Batch.Progress()` in iterator order. A progress-only batch can contain no records. Its `LastCursor()` is zero, so do not use that value as its coverage. Commit preceding record changes before saving the inclusive progress cursor. The typed client exposes the same methods.

`Batch.CaughtUp()` identifies coverage through a finite live-edge target captured when that live subscription started. Sealed-page progress does not set it. A connected socket or a sampled client statistic does not prove that active records reached the app. A skipped download, decode, or delivery failure prevents further coverage certification for that iterator run.

To unlock an initially empty view, bind the app's checkpoint to `archiveId`. Read the exact space's current `initialImportToken` and `initialImportThrough`. Wait until the app commits coverage through that fence and commits a live caught-up statement. A present cursor of `"0"` is valid proof for an empty archive. An absent field is not proof. Clear saved readiness after app restart and recheck the daemon's current generation.

The first import of each space forces archive data to disk before it reports ready. During this flush, a shared lock delays other source updates. This keeps the completion proof ordered with deletion and enrollment. A slow disk can therefore delay updates for other spaces.

Keep the editor locked during failed imports, unfinished replay recovery, or inactive account visibility. The fence describes a completed import, not current viewer permission or every later write. Continue to authorize blob downloads with the signed-in user's credential. Do not expose the app-wide status response to browsers.


Before deployment, exercise these cases:

1. Refuse missing or incorrect broker credentials before parsing the body.
2. Reject unmanaged spaces and malformed provider inputs.
3. Obtain fresh delegations without browser cookies and honor acquisition-local exclusions.
4. Exercise refresh, replacement consent, scope narrowing, logout, and stale save/delete races.
5. End the owner's grant and continue through an eligible known reader.
6. End all eligible grants and retain data while authorization becomes unavailable.
7. Backfill an existing record and project an authority-signed live write through the real relay.
8. Restart the app and daemon without losing grants, data, or cursor progress.
9. Replay duplicate writes/deletes and interrupted reset replacements without cross-space damage.
10. Deactivate an author and make sure that all contribution and blob effects disappear.
11. Start a fresh projection while inactive, then reactivate without another authored write.
12. Exercise deactivation during paused recovery without losing canonical state or cached bytes.
13. Apply confirmed account deletion and signed space deletion without confusing them with authorization failure.

Use controlled OAuth, PDS, and authority fixtures with the real archive for repeatable integration checks. Use real HTTP serving paths, not only copied-message mocks. Keep performance tests separate from these correctness scenarios.

## Reference implementation

The sibling `../bulletin` checkout is a complete app integration, not a dependency of Indigo. Its provider selects the board owner and observed readers. Its projection uses the targeted recovery design described above.

Use these entry points to study the implementation:

| Concern | Bulletin path |
| --- | --- |
| Generation-bound grants | `lib/auth/grants.ts`, `lib/auth/client.ts` |
| Scope coverage and provider | `lib/auth/space-read-scope.ts`, `lib/auth/space-sync-provider.ts` |
| Indexed reader hints | `lib/db/space-read-candidates.ts` |
| Spaces-compatible TypeScript client | `vendor/jetstream` |
| Catalogue route | `app/xrpc/network.bsky.spacesync.listManagedSpaces/route.ts` |
| Signed relay | `lib/sync/service-auth.ts`, `lib/sync/forward.ts` |
| Sequential fold and history recovery | `lib/sync/materializer.ts`, `lib/sync/projection-rebuild.ts`, `lib/db/queries.ts` |
| Viewer credentials and images | `lib/atproto/space-credential.ts`, `app/api/images/route.ts` |
| Operator setup | `README.md`, `DEPLOY.md` |

Adapt the app's space policy and collection schemas rather than copying Bulletin's follower rules. Keep the trust boundaries, grant lifecycle, scoped keys, and recovery invariants intact. The [Go runtime](spacesync) and [Jetstream protocol documentation](third_party/jetstream/docs/README.md) provide the corresponding daemon details.
