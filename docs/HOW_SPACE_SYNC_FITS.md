# How space-sync fits into your app

Use space-sync when your app needs a local view of records from many protected spaces. Your app writes through the user's PDS. space-sync imports existing records, follows changes, and supplies one private stream for your database.

This guide assumes that you know public atproto. It follows the [trailfeed demo](../demo/trailfeed/README.md), with activities, reader permissions, and cheers. File parsing, maps, and frontend code stay outside this guide.

## Why not read directly from the PDS?

For one record in one space, a direct read can be enough. A feed needs more: records from several spaces, ongoing updates, local queries, and recovery after interruptions. The public firehose does not carry these protected records.

You can build that synchronization inside your app. You then own writer discovery, credential exchange, initial imports, signed reads, record verification, notifications, and replay. space-sync does that work and supplies a Jetstream-compatible stream.

Your app still owns OAuth sessions, space membership, writes, and viewer access. It also owns the database queries that turn synchronized records into a product. space-sync does not build the feed or decide who sees it.

## Follow Alice's activity and Bob's cheer

Alice and Bob each sign in and create a protected trailfeed space. Alice allows Bob to read her space. Bob can view Alice's activities, but cannot write records in her space.

Alice uploads a ride. Its activity record and original route blob live on her PDS. Bob cheers that ride. The cheer record lives in Bob's space and references Alice's full activity address.

The app consumes both records through space-sync. Its SQLite view joins the cheer to the activity and supplies the feed and counts. A request for the feed does not need to fetch every activity and cheer from the PDS again.

| Record | Where it lives | What the app derives |
| --- | --- | --- |
| Alice's activity | Alice's space | An activity card with its summary and route reference. |
| Bob's cheer | Bob's space | A cheer count and Bob's current cheer state. |
| Another owner's activity | That owner's space | Another card, if the viewer has current read access. |

The demo uses one configured PDS for its accounts. This story needs separate spaces, not separate PDS hosts. Each space has its own owner and membership.

## Divide the work at two connections

The app opens a private control WebSocket to space-sync. The daemon asks for the app's catalogue of managed spaces and fresh authorization for each space. The app also sends hints when it registers a new space.

A separate consumer reads the daemon's private record stream and updates SQLite. This is the return path for both activities and cheers. The control WebSocket does not carry those record events.

Authorities use a separate public callback listener. It is not either private app connection.

| Connection | Trailfeed configuration | Purpose |
| --- | --- | --- |
| App control WebSocket | `TRAILFEED_SPACE_SYNC_APP_URL` | Catalogue requests, authorization responses, and new-space hints. |
| Archive stream and status | `TRAILFEED_SPACE_SYNC_URL` | Replay, live record events, and source status. |
| Public notification listener | Daemon `--public-origin` | DID document and signed callbacks from space authorities. |

Go apps can use [`appclient`](../appclient) for the control connection. Its backend implements these methods:

```go
ListManagedSpaces(context.Context) ([]syntax.SpaceRef, error)
Authorize(context.Context, appclient.AuthorizationRequest, func(appclient.Authorization) error) error
```

Trailfeed connects them to SQLite and saved OAuth sessions in [`sync.go`](../demo/trailfeed/sync.go). Run `Client.Run`, the projection consumer, and the HTTP server together, as [`main.go`](../demo/trailfeed/main.go) does. For another language, implement the [app WebSocket protocol](APP_WEBSOCKET_PROTOCOL.md) on your server.

## Register a space and authorize synchronization

Login saves the user's OAuth session and creates or adopts their trailfeed space. The app commits that space to its catalogue before it calls `notifySpaceAvailable`. A lost hint does not undo registration. Periodic catalogue reconciliation recovers the missed hint.

```mermaid
sequenceDiagram
    actor Alice
    participant App as Trailfeed app
    participant PDS as Configured PDS
    participant Sync as space-sync
    participant Authority as Space authority

    Alice->>App: Sign in
    App->>PDS: Complete OAuth consent
    App->>App: Save the session
    App->>PDS: Create or adopt Alice's private space
    App->>App: Commit the managed space
    App->>Sync: notifySpaceAvailable hint
    Sync->>App: listManagedSpaces
    App-->>Sync: Managed space catalogue
    Sync->>App: getAuthorization for Alice's space
    App->>PDS: Obtain a fresh delegation through Alice's session
    App-->>Sync: Delegation, grant ID, optional client attestation
    Sync->>Authority: Exchange the proof for a bound credential
    Note over Sync,Authority: Register notifications and discover writers
    Sync->>PDS: Fetch and verify existing records
    Sync-->>App: Private record stream
    App->>App: Apply records to SQLite
```

Bob enrolls his own space through the same path. His login does not grant write access to Alice's space. Adding him as a reader changes Alice's native space membership, not the daemon's catalogue.

The app retains OAuth access tokens, refresh tokens, and private client keys. It supplies a fresh delegation for each credential acquisition. The daemon exchanges that proof with its own key. Confidential clients also supply a fresh client attestation for the space authority.

The saved consent must include whole-space `read`. `read_self` is not enough. Trailfeed uses the space owner's saved grant, not an approved reader's grant, for background synchronization.

Before responding, the app makes sure that consent, scope, and catalogue membership remain current. It holds its access lock until the response callback returns. This prevents logout from racing the final authorization decision.

Trailfeed uses `com.atproto.space.createSpace` and `com.atproto.memberspace.*`. Its private member policy gives the owner write access and approved readers read access. Do not copy the older `com.atproto.simplespace.*` setup from another demo. See [`spaces.go`](../demo/trailfeed/spaces.go) and [`auth.go`](../demo/trailfeed/auth.go).

## An activity write returns through the stream

Alice's upload goes to the PDS, not straight into the local activity table. The app parses the file, uploads the original blob, and creates an activity record with the blob reference and summary. The upload limit is 2 MiB.

```mermaid
sequenceDiagram
    actor Alice
    participant App as Trailfeed app
    participant PDS as Configured PDS
    participant Authority as Space authority
    participant Sync as space-sync

    Alice->>App: Upload an activity
    App->>App: Require Alice's current session and own space
    App->>PDS: Upload the original route blob
    PDS-->>App: Blob reference
    App->>PDS: Create the activity record in Alice's space
    PDS-->>App: Accepted record URI and CID
    App-->>Alice: Upload confirmed, awaiting stream delivery
    Authority->>Sync: Signed notifyWrite callback
    Sync->>PDS: Fetch and verify changed records
    Sync-->>App: Activity record event
    App->>App: Commit activity metadata and stream progress
    Alice->>App: Reload the feed
    App-->>Alice: Synchronized activity card
```

PDS acceptance and local visibility are separate events. The `notice=uploaded` response confirms the upload and record write. It does not mean that the activity reached SQLite. Reload after stream delivery to see the card.

The callback announces a change. It is not the record payload. Authorities send signed callbacks directly to space-sync, which fetches and verifies the data. The app does not relay notifications.

Activity deletion follows the same split. The app deletes the record through the owner's PDS, then the stream removes it from the projection. The daemon does not upload, edit, or delete activities for the app.

See [`activities.go`](../demo/trailfeed/activities.go) for writes and [`projection.go`](../demo/trailfeed/projection.go) for the synchronized view.

## A cheer joins records from two spaces

Bob can cheer an activity that he can currently read. The app writes the cheer into Bob's own space, not Alice's. Its target is the activity's full address, including the space, author, collection, and record key.

```mermaid
sequenceDiagram
    actor Bob
    participant App as Trailfeed app
    participant PDS as Configured PDS
    participant Authority as Space authority
    participant Sync as space-sync

    Bob->>App: Cheer Alice's activity
    App->>Authority: Establish Bob's current access to Alice's space
    App->>PDS: Create the cheer in Bob's space
    PDS-->>App: Cheer accepted
    Note over App: Do not insert a local cheer row here
    Authority->>Sync: Signed notifyWrite callback for Bob's space
    Sync->>PDS: Fetch and verify Bob's changed records
    Sync-->>App: Cheer record event
    App->>App: Commit the cheer and stream progress
    Bob->>App: Reload the feed
    App->>Authority: Establish current access to candidate activity spaces
    App->>App: Query visible activities and join synchronized cheers
    App-->>Bob: Alice's activity with its updated cheer count
```

The cheer uses a deterministic record key for the cheerer and activity. Removing the cheer deletes that same record. Neither action writes directly to the local `cheers` table. Archive replay reconstructs the table from records.

The app shows counts only on activities that the viewer can read. The activity owner sees the same count. Treat these counts as app-derived information, not permission to expose the underlying private archive.

Readers can see the count without read access to each cheerer's space. That is a trailfeed policy for derived information, not a general Spaces permission. Define this policy explicitly in your own app.

This is the reason to keep a local view: the app joins records across spaces while space-sync keeps those records current. See [`cheers.go`](../demo/trailfeed/cheers.go), [`projection.go`](../demo/trailfeed/projection.go), and [`web.go`](../demo/trailfeed/web.go).

## Synchronization permission is not viewer permission

The daemon archive combines records from all managed spaces. A daemon credential does not authorize every browser to read those records. Keep the archive private and enforce current viewer access in your app.

Before serving a feed, trailfeed reads current membership through each relevant owner's saved grant. If it cannot establish permission, it withholds that owner's activities. An approved reader's login does not replace a missing owner grant.

The same rule applies to route blobs. The app uses the activity owner's grant to obtain a fresh read credential and fetch the protected blob. It makes sure that the viewer still has access before and after the download. It also authenticates the blob's CID, size, and format.

The app caches parsed route geometry, but not the original file bytes. Current access rules still protect the route endpoint. There is no public blob-by-CID route. space-sync archives the record's blob reference, not the blob content.

Removing a reader blocks later app reads. If remote removal fails or its result is uncertain, the app retains a local denial. Removal does not retract previous responses or erase retained archive records.

These are access controls, not end-to-end encryption. The PDS, authority, app host, and daemon host can read the data. The private archive is a backend data source, not a public feed endpoint.

## Recovery belongs in the app too

The app commits projected record changes and stream progress together. After a restart, it resumes from committed progress. The stream cursor belongs to this daemon archive, not the public account firehose.

A successful write response, connected socket, or empty activity list does not prove complete synchronization. Inspect daemon source status and the app's consumer state separately. Trailfeed does not gate its feed on per-space initial import proofs.

The projection handles account changes, scoped resets, removed repositories, and deleted spaces as well as normal commits. Account reactivation can require replay of retained history. The app rebuilds its local view before it publishes the recovered feed.

Trailfeed binds its saved checkpoint to the archive URL, not `archiveId`. Keep the app database and matching daemon archive across restarts. Replacing the archive at the same URL does not make an old cursor safe to reuse.

The broader [app development guide](SPACE_SYNC_APP_GUIDE.md) covers archive identity, ordered progress, and import proofs for apps that require complete initial state. Those are application requirements, not a property of a connected WebSocket.

## Deploy the same two processes

Use the app and daemon from the same checkout. You need a compatible Spaces PDS and authority, not just ordinary public repository APIs. The services must support this checkout's credentials, STAR snapshots, response MACs, and dedicated writer P-256 `#atproto_kem` keys.

The native recipe needs Go 1.27.2, `goat`, `jq`, OpenSSL, and an HTTPS reverse proxy. Use a hostname dedicated to trailfeed. Do not share its OAuth metadata and callback origin with another demo.

### Publish the three schemas

Run commands from the repository root. Replace these `com.example` identifiers with identifiers in your own namespace. Keep the same exports for publication and app startup.

```sh
export TRAILFEED_SPACE_TYPE='com.example.trailfeed'
export TRAILFEED_ACTIVITY_COLLECTION='com.example.trailactivity'
export TRAILFEED_CHEER_COLLECTION='com.example.trailcheer'
export GOAT="${GOAT:-$(command -v goat || printf '%s' "$HOME/go/bin/goat")}"

bash demo/trailfeed/publish-lexicons.sh --dry-run
```

To publish, replace `publisher.example` with your publisher account. Use an app password for the publisher login. If login fails, stop before publication. The publication script creates or replaces three public schema records.

```sh
read -r -s -p 'Publisher app password: ' GOAT_PASSWORD
printf '\n'
GOAT_PASSWORD="$GOAT_PASSWORD" "$GOAT" account login --username publisher.example
unset GOAT_PASSWORD
bash demo/trailfeed/publish-lexicons.sh
```

Configure the `_lexicon` DNS TXT records printed by the publication script before OAuth login. The app's `/lexicons/<nsid>.json` routes serve the configured schemas, but do not publish them. Publish both record schemas and the space declaration that permits them.

### Create the shared broker secret

Create a private secret file for this installation. The command preserves an existing file. Both processes read the same file at startup.

```sh
umask 077
mkdir -p demo/trailfeed/.secrets
if [ ! -e demo/trailfeed/.secrets/trailfeed-broker-token ]; then
  (set -C; openssl rand -hex 32 > demo/trailfeed/.secrets/trailfeed-broker-token)
fi
export TRAILFEED_BROKER_TOKEN_FILE="$PWD/demo/trailfeed/.secrets/trailfeed-broker-token"
```

Do not commit or print the broker secret. It authenticates the private app control connection, not OAuth or authority callbacks. If you rotate it, restart both processes. Protect saved OAuth sessions, app keys, and database backups too.

### Route HTTPS to the correct listeners

Replace `https://trailfeed.example.com` with your public app origin. Use the same value for the daemon's public origin in this recipe. The public app URL must be an HTTPS root without a port, path, credentials, query, or fragment.

| Public route | Native upstream |
| --- | --- |
| `GET /.well-known/did.json` | Daemon notification listener at `http://127.0.0.1:3004` |
| `POST /xrpc/com.atproto.space.notifyWrite` | Daemon notification listener at `http://127.0.0.1:3004` |
| `POST /xrpc/com.atproto.space.notifySpaceDeleted` | Daemon notification listener at `http://127.0.0.1:3004` |
| App pages, assets, OAuth routes, and schemas | Trailfeed app at `http://127.0.0.1:3000` |

The daemon automatically serves its DID document. This origin produces `did:web:trailfeed.example.com#space-sync`. Do not add an interactive proxy login challenge to the document or signed callbacks.

Keep the archive on port 3002 and app control listener on port 3003 private. Do not cache protected app responses at the proxy. The [trailfeed README](../demo/trailfeed/README.md#public-https-and-private-services) includes a Caddy example for this routing.

### Start the app and daemon

Keep the schema and broker exports in the app shell. Replace the PDS URL with the server that hosts your test accounts. Replace the public URL with your dedicated HTTPS origin.

```sh
umask 077
mkdir -p data/trailfeed data/trailfeed-space-sync
export TRAILFEED_PDS_URL='https://your-spaces-pds.example'
export TRAILFEED_PUBLIC_URL='https://trailfeed.example.com'
export TRAILFEED_DATA_DIR='./data/trailfeed'
export TRAILFEED_SPACE_SYNC_URL='http://127.0.0.1:3002'
export TRAILFEED_SPACE_SYNC_APP_URL='http://127.0.0.1:3003'

go run ./demo/trailfeed
```

In another shell, start the daemon from the repository root. Use the same public origin and broker file. The original shell does not pass its exports to this shell.

```sh
go run ./cmd/space-sync \
  --app-listen 127.0.0.1:3003 \
  --notification-listen 127.0.0.1:3004 \
  --public-origin https://trailfeed.example.com \
  --listen 127.0.0.1:3002 \
  --broker-token-file "$PWD/demo/trailfeed/.secrets/trailfeed-broker-token" \
  --public-jetstream-url https://jetstream.us-east.bsky.network/ \
  --data-dir ./data/trailfeed-space-sync
```

Do not add `--relay-only` if you need existing activities and cheers. The public Jetstream supplies account status changes, not private activity records. Open the public HTTPS app URL for login, not the private HTTP listener.

The native app defaults to confidential OAuth and persists its signing key. Its checked-in frontend bundle is embedded in the Go binary. You do not need Node.js to run that bundle. Frontend rebuild instructions remain in the demo README.

### Use Compose as an alternative

The [Compose file](../demo/trailfeed/compose.yaml) runs `app`, `space-sync`, and `cloudflared`. It builds both Go programs and the frontend bundle. Keep the schema exports and broker file from the earlier steps.

Set `TRAILFEED_PDS_URL` and `TRAILFEED_PUBLIC_URL` for your installation. Set `SPACE_SYNC_PUBLIC_ORIGIN` to the daemon's public origin. Supply `CLOUDFLARE_TUNNEL_TOKEN` through private environment management before starting Compose.

Configure the tunnel's DID document and two notification routes to reach `http://app:3004`. Route the remaining app traffic to `http://app:3000`. The [Compose instructions](../demo/trailfeed/README.md#run-with-docker-compose) give the ordered route rules.

```sh
export SPACE_SYNC_PUBLIC_ORIGIN="$TRAILFEED_PUBLIC_URL"
docker compose -f demo/trailfeed/compose.yaml up --build -d
```

Compose defaults to public OAuth, unlike native startup. Its archive and app control listeners stay on shared container loopback at ports 3002 and 3003. The file publishes only UI port 3000 and notification port 3004 on host loopback.

Do not replace the private URLs with Docker service names. The private client accepts localhost or supported literal private addresses, not arbitrary DNS names. Compose shares the app's network with the daemon so both can use loopback.

Keep the `trailfeed-data` and `space-sync-data` volumes and the same Compose project name across restarts. Do not remove volumes with `down -v`. The Compose broker source is fixed at `demo/trailfeed/.secrets/trailfeed-broker-token`, regardless of the host's `TRAILFEED_BROKER_TOKEN_FILE` value.

## Show the full story in a demo

Use two dedicated accounts on the configured PDS and a non-sensitive GPX, TCX, or FIT file. The steps create activity and cheer records and change membership. Do not use personal activity data for this walkthrough.

1. Sign in as Alice.
2. Upload a test activity.
3. Reload until the synchronized activity appears.
4. Allow Bob through `Who can see`.
5. Sign in as Bob in a separate browser session.
6. Make sure that Alice's activity appears in Bob's feed.
7. Cheer Alice's activity as Bob.
8. Reload until the synchronized cheer count changes.
9. Open Alice's feed and make sure that it shows the same count.
10. Remove Bob from Alice's access list.
11. Make sure that a later Bob request cannot read Alice's activity or route.
12. Restart the app and daemon without deleting data.
13. Make sure that the permitted feed returns after recovery.

Explain the three boundaries during the walkthrough: the PDS accepts writes, space-sync supplies records, and the app applies viewer policy. A successful write response does not prove stream delivery. A synchronized record does not grant browser access.

For native operation, inspect private source status from the app host:

```sh
curl -fsS 'http://127.0.0.1:3002/xrpc/network.bsky.spacesync.getStatus?limit=1000'
```

Inspect source authorization, import progress, errors, and the archive identity. If the response includes a `cursor`, request the next page with it. Compare daemon status with app consumer errors and rebuilding state. An HTTP 200 or `phase: steady` is not proof that Bob's feed is current or authorized.

## Gotchas when you build your own app

Do not treat this demo's product rules as daemon features. Trailfeed uses owner grants, owner-only writes, and one app process per database. Your app must choose its own policy for sharing, consent loss, and derived data.

| Mistake | What to do instead |
| --- | --- |
| Read private activity records from the public firehose | Supply space permissions and consume the daemon's private stream. |
| Treat a new-space hint as membership or import completion | Commit the catalogue first, then track import and consumer state separately. |
| Give Bob write access to Alice's space for a cheer | Store Bob's cheer in Bob's space and reference Alice's full activity address. |
| Write local activity or cheer rows after PDS success | Let space-sync events maintain those tables. Treat PDS acceptance separately. |
| Treat a synchronized record as viewer permission | Make sure that the viewer has current access on each serving path. |
| Fall back silently when the owner grant disappears | Withhold protected content unless the app can establish access. |
| Key records only by author and record path | Use `(space, authorDid, collection, rkey)` to separate spaces. |
| Restore the app database against an unrelated archive | Preserve the matching app and archive state. Do not reuse a cursor from another source. |
| Treat archive volumes as route-file backups | Back up original blobs through a separate PDS procedure. |
| Scale the demo with several app replicas | Run one app process. Its OAuth refresh and access locks do not coordinate across processes. |

A timeout does not prove that a remote write failed. Do not blindly repeat an uncertain activity upload. Use synchronized state and a product-specific retry policy. The cheer's deterministic key does not make every app operation safe to repeat.

Keep the public app origin stable. Changing it against existing app data fails rather than mixing OAuth identities. New consent is required if an older grant lacks the activity or cheer permissions. Changing OAuth client mode ends saved app grants but keeps synchronized records.

For a basic filesystem backup, stop both processes first. SQLite WAL can hold changes outside the main database file. Preserve the app database, daemon archive, signing keys, and broker secret. Protect all backups as private data.

## Read the implementation by boundary

Start with [`sync.go`](../demo/trailfeed/sync.go) for the catalogue and authorization backend. Read [`activities.go`](../demo/trailfeed/activities.go) and [`cheers.go`](../demo/trailfeed/cheers.go) for PDS writes. Read [`projection.go`](../demo/trailfeed/projection.go) for record handling and recovery.

Then read [`web.go`](../demo/trailfeed/web.go) and [`spaces.go`](../demo/trailfeed/spaces.go) for current viewer access. The [app development guide](SPACE_SYNC_APP_GUIDE.md) covers the broader integration rules. The [app WebSocket protocol](APP_WEBSOCKET_PROTOCOL.md) defines the control connection for other languages.

The split stays the same: space-sync keeps authorized records current across spaces. Your app joins those records into a local product view and decides who can read it.

The [draft design RFD](RFD_SPACE_SYNC_DESIGN.md) records the goals, architecture, tradeoffs, and implementation history.
