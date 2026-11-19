# How jetstream-spaces fits into your app

jetstream-spaces turns records from protected AT Protocol Spaces into a private stream of events. Your app tells it which spaces to follow and supplies permission to read them. jetstream-spaces imports existing records and streams later changes, so your app does not have to read each space separately to stay current.

Your app can use those events to maintain a database, but the stream is not tied to a database or a particular kind of app. This guide uses the [trailfeed demo](../demo/trailfeed/README.md) to show one integration: a private activity app that combines activities and cheers from different users' spaces.

If you're writing TypeScript, the [Build a Shared Space App tutorial](https://atproto.com/guides/shared-space-tutorial) is the quickest way in. The rest of this page walks through the same ideas in more depth.

This guide assumes familiarity with public atproto. A Personal Data Server (PDS) stores an account's records and blobs. A space authority controls access to a space. Both services must support the same draft Spaces APIs as jetstream-spaces. Read the [protocol requirements](JETSTREAM_SPACES_APP_GUIDE.md#build-an-app-with-jetstream-spaces) before choosing services.

## How the app and jetstream-spaces split the work

Your app handles login, space membership, and writes through users' PDSes. A catalogue is the app's saved list of managed spaces. jetstream-spaces reads the spaces that your app authorizes and delivers their records through its event stream. The app then decides how to use those records and who can see the result.

In trailfeed, the integration has four parts:

| App responsibility | Trailfeed implementation |
| --- | --- |
| Tell jetstream-spaces which spaces to follow and authorize its reads | [`sync.go`](../demo/trailfeed/sync.go) connects the app's saved OAuth sessions and space catalogue to jetstream-spaces. |
| Write activities and cheers to the user's PDS | [`activities.go`](../demo/trailfeed/activities.go) and [`cheers.go`](../demo/trailfeed/cheers.go) create and delete the records. |
| Build a local view from incoming events | [`projection.go`](../demo/trailfeed/projection.go) applies the events to SQLite and saves stream progress. |
| Check each viewer's access before serving data | [`web.go`](../demo/trailfeed/web.go) and [`spaces.go`](../demo/trailfeed/spaces.go) enforce the current sharing rules. |

The local view lets trailfeed query activities and cheer counts together. jetstream-spaces keeps the underlying records current, but does not build the activity list or decide which activities a viewer can read.

The PDS stores the original records. jetstream-spaces keeps a verified copy in its archive, and trailfeed builds its local view from that copy. A projection is a local view built from events. Archive replay can rebuild the projection's record tables, but it cannot restore OAuth sessions or the app's catalogue of spaces.

```mermaid
flowchart LR
    Viewer[Signed-in viewer] <-->|App pages and authorized reads| App[App backend and projection]
    App -->|OAuth, record writes, and blob transfers| PDS[User PDSes]
    App <-->|Private app control| Sync[jetstream-spaces and archive]
    Sync -->|Private record and lifecycle events| App
    Sync -->|Credential exchange and writer inventory| Authority[Space authority]
    Authority -->|Public callbacks with per-space tokens| Sync
    Sync -->|Fetch and verify records| PDS
    Accounts[Public account Jetstream] -->|Account lifecycle events| Sync
```

The public account stream supplies account status changes, not protected records. Those records reach jetstream-spaces through authorized PDS reads. Viewers receive data through the app's access checks.

## Why not read directly from the PDS?

A direct read can be enough when your app needs one record from one space. If it needs records from many spaces, it also needs a way to discover existing records and follow later writes and deletions. The public atproto firehose does not carry these protected records.

Without jetstream-spaces, the app must contact the services for each space, obtain read credentials, fetch and verify records, and keep up with changes. jetstream-spaces handles that process and combines the results into one private, Jetstream-shaped event stream. The stream supports replay of archived records as well as live updates.

## The example: Alice's activity and Bob's cheer

Alice and Bob each sign in to trailfeed with their Atmosphere accounts, and the app sets up a protected space for each of them. Alice adds Bob as a reader of her space, so he can view her activities but cannot write records there.

Alice uploads a ride. Its activity record and original route file live on her PDS. Bob cheers the ride, which creates a record in Bob's own space that references Alice's activity.

jetstream-spaces delivers both records to the app. Trailfeed stores them in SQLite and joins the cheer to the activity when it builds the viewer's activity list. Here, an activity list is a page in the app, not an atproto feed generator.

| Record | Where it lives | How trailfeed uses it |
| --- | --- | --- |
| Alice's activity | Alice's space | Shows an activity card with its summary and route reference. |
| Bob's cheer | Bob's space | Adds to the activity's cheer count and records Bob's cheer state. |

This gives the app a queryable view across spaces without fetching every activity and cheer from the PDS for each page request.

## Two clients, one private listener

The app runs a control client and a separate event consumer. Both use the daemon's private `--addr` address, which defaults to `127.0.0.1:3002`. The control client opens a WebSocket. The event consumer uses HTTP for archive downloads and a WebSocket for recent and live events.

| Client | Private endpoints | Purpose |
| --- | --- | --- |
| App control | WebSocket at `/app` | jetstream-spaces requests the app's list of spaces and fresh read authorization. The app sends hints about newly registered spaces. |
| Event consumer | HTTP archive routes and WebSocket at `/xrpc/network.bsky.jetstream.spaces.subscribeEvents` | The consumer replays matching archived events after its saved cursor, then follows live events. See the [endpoint table](JETSTREAM_SPACES_APP_GUIDE.md#7-consume-the-private-archive-into-a-projection). |

The consumer can select collections, authors, and space types. A new projection can replay from sequence zero, while a restarted consumer resumes after its saved cursor. Replay returns the matching history that the archive still retains and permits serving. It does not return every past version of every record.

The app initiates the control connection, then handles the daemon's `listManagedSpaces` and `getAuthorization` requests on it. The app sends `notifySpaceAvailable` in the other direction. Record events travel through the event consumer, which updates SQLite in trailfeed.

The control connection uses a shared broker secret and the `jetstreamspaces.app.v1` WebSocket subprotocol. The daemon accepts one active control connection. Keep this client in the backend and plan coordination before adding app replicas. See the [connection rules](APP_WEBSOCKET_PROTOCOL.md#connection-and-authentication).

The private listener combines records from all managed spaces. Keep it reachable only by trusted backend services. Event filters select which events a consumer receives, but they do not enforce viewer access or restrict archive downloads.

Separately, jetstream-spaces exposes a public HTTP listener for authority callbacks. It receives registration challenges and space-update hints with per-space secret tokens. These callbacks go directly to jetstream-spaces. Configure its public HTTPS origin and proxy as described in the [startup guide](JETSTREAM_SPACES_APP_GUIDE.md#10-start-the-app-and-daemon).

## Go and TypeScript SDKs

Both SDKs implement the two clients above. The [app WebSocket protocol](APP_WEBSOCKET_PROTOCOL.md) defines the control connection for other languages.

| Integration task | TypeScript ([`@bsky/space-sync`](https://npmx.dev/package/@bsky/space-sync)) | Go |
| --- | --- | --- |
| App control | `SpaceSyncController` connects the daemon to your catalogue and OAuth client. | [`appclient`](../appclient) connects the daemon to your catalogue and authorization backend. |
| Archive replay and live events | `SpaceSyncStream`, with `SpaceSyncIndexer` to dispatch record and lifecycle events. | [`jetstream`](../jetstream) with `jetstream.WithSpaces()`. |

Trailfeed uses the Go packages. For the same integration in TypeScript, see the [Build a Shared Space App tutorial](https://atproto.com/guides/shared-space-tutorial) on atproto.com.

## Register a space and authorize synchronization

When Alice signs in to trailfeed, she authorizes the app through OAuth with her Atmosphere account. Trailfeed saves her session and creates a protected space, or adopts an existing compatible one.

The app adds Alice's space to its saved catalogue. It then sends `notifySpaceAvailable` over the control connection to prompt jetstream-spaces to check the new space. If that hint is lost, jetstream-spaces still discovers the space when it next reads the catalogue.

jetstream-spaces asks the app for read authorization for Alice's space. The app uses her saved session to provide a fresh, short-lived delegation, which lets jetstream-spaces obtain its own read credential. OAuth access tokens, refresh tokens, and private client keys stay in the app.

A delegation is a single-use proof for credential exchange. The daemon exchanges it at the authority using its own key. Each new attempt needs a fresh proof. The app must keep refreshable OAuth sessions in durable storage so background synchronization can continue after a browser closes.

A grant is saved OAuth consent and its session. The granted OAuth scope must allow whole-space `read`. `read_self` cannot authorize reading other authors' records. One eligible reader can authorize a space, even when several authors write there. Trailfeed chooses the owner's grant, as shown in its [control adapter](../demo/trailfeed/sync.go).

```mermaid
sequenceDiagram
    actor Alice
    participant App as Trailfeed app
    participant PDS as Alice's PDS
    participant Sync as jetstream-spaces
    participant Authority as Space authority

    Alice->>App: Sign in with an Atmosphere account
    App->>PDS: Complete OAuth authorization
    App->>App: Save Alice's session
    App->>PDS: Create or adopt Alice's protected space
    App->>App: Add the space to the catalogue
    App->>Sync: notifySpaceAvailable
    Sync->>App: listManagedSpaces
    App-->>Sync: Catalogue including Alice's space
    Sync->>App: getAuthorization for Alice's space
    App->>PDS: Obtain a fresh read delegation using Alice's session
    App-->>Sync: Read delegation
    Sync->>Authority: Exchange delegation for a read credential
    Note over Sync,Authority: Register notifications and discover record writers
    Sync->>PDS: Fetch and verify existing records
    Sync-->>App: Record events over the event stream
    App->>App: Apply records to SQLite
```

When Bob signs in, trailfeed adds Bob's own space to the same catalogue. Alice adding Bob as a reader is a separate action: it changes who can read Alice's space, not which spaces the app asks jetstream-spaces to follow.

The app remains responsible for deciding whether it can authorize synchronization. It must refuse a request if the saved consent or read permission is no longer valid. The [app development guide](JETSTREAM_SPACES_APP_GUIDE.md#5-implement-the-authorization-provider) covers grant selection and the checks required before returning authorization.

To stop following a space, remove it from the catalogue and change the catalogue revision. Catalogue reconciliation reads the full list and applies additions and removals. It runs after connection and periodically, with a default interval of one minute. A long or failed pass can delay withdrawal beyond that interval. See [removing and re-adding a space](JETSTREAM_SPACES_APP_GUIDE.md#removing-and-re-adding-a-space) for event behavior.

## An activity write returns through the event stream

When Alice uploads an activity, the app writes to her PDS rather than directly to its local activity table. It uploads the original route file as a blob, then creates an activity record containing the blob reference and activity summary.

```mermaid
sequenceDiagram
    actor Alice
    participant App as Trailfeed app
    participant PDS as Alice's PDS
    participant Authority as Space authority
    participant Sync as jetstream-spaces

    Alice->>App: Upload an activity
    App->>PDS: Upload the original route blob
    PDS-->>App: Blob reference
    App->>PDS: Create the activity record in Alice's space
    PDS-->>App: Record accepted
    App-->>Alice: Upload accepted
    Authority->>Sync: Token-authenticated notifySpaceUpdate
    Sync->>PDS: Fetch and verify changed records
    Sync-->>App: Activity record event over the event stream
    App->>App: Update the local activity view and save stream progress
    Note over App: The activity is available to authorized viewers
```

The PDS write response confirms that the record was stored. Trailfeed's local view changes only when its consumer processes the corresponding event from jetstream-spaces. These steps happen asynchronously, so a successful upload does not mean that the local view is already current.

The notification and the record event are different messages. The authority tells jetstream-spaces that a write occurred. jetstream-spaces then fetches the changed records from the PDS, verifies them, and sends the resulting events to the app over the event WebSocket.

Activity deletion follows the same path. The app deletes the record through Alice's PDS, and its event consumer removes the activity from SQLite when the deletion arrives. jetstream-spaces does not upload, edit, or delete activities for the app.

Once the PDS confirms the write, the app can treat the record as saved. jetstream-spaces will pick it up and deliver it to the app while synchronization remains authorized and the services are reachable. The app does not need to repeat the write just because its local view is still catching up.

If the write request times out, the app needs to establish whether the PDS stored the record before deciding to retry. An app that chooses and saves the record key before writing can check that exact address on the PDS. Trailfeed currently lets the PDS choose the activity's key, so it cannot resolve a timed-out write by looking up a previously saved address. An empty local activity list does not prove that the write failed.

## A cheer connects records from two spaces

Bob can cheer an activity that he can currently read. The app writes the cheer into Bob's space because it is Bob's contribution, not a change to Alice's activity. The cheer references the activity's full address, including its space, author, collection, and record key.

```mermaid
sequenceDiagram
    actor Bob
    participant App as Trailfeed app
    participant PDS as Bob's PDS
    participant Authority as Space authority
    participant Sync as jetstream-spaces

    Bob->>App: Cheer Alice's activity
    App->>Authority: Check Bob's current access to Alice's space
    App->>PDS: Create the cheer in Bob's space
    PDS-->>App: Cheer accepted
    Authority->>Sync: Token-authenticated notifySpaceUpdate for Bob's space
    Sync->>PDS: Fetch and verify Bob's changed records
    Sync-->>App: Cheer record event over the event stream
    App->>App: Update the local cheer view and save stream progress
    Bob->>App: View the activity list
    App->>Authority: Check Bob's current access to the activity spaces
    App->>App: Query visible activities and join synchronized cheers
    App-->>Bob: Alice's activity with its updated cheer count
```

Creating or removing a cheer changes the record on Bob's PDS. Neither action writes directly to the local `cheers` table. The event consumer maintains that table, so replaying the archived records can rebuild it.

Trailfeed shows the same cheer count to everyone who can read the activity, even if they cannot read each cheerer's space. That is trailfeed's policy for information derived from private records, not a permission that jetstream-spaces grants. Your app must decide what it can expose from the records it consumes.

## Synchronization permission is not viewer permission

jetstream-spaces can read all the spaces that the app authorizes, but a signed-in viewer does not automatically have access to all those records. Keep the combined archive private and check the viewer's current access before returning app data.

For example, before showing Bob an activity from Alice's space, trailfeed checks that he is still allowed to read that space. If it cannot establish his permission, it does not return the activity. Having Alice's record in SQLite is not enough to authorize the response.

Blobs do not pass through jetstream-spaces. It delivers the activity record with its blob reference, not the original route file. To display or download the route, the app fetches the blob separately from the PDS and enforces the viewer's access on that path too.

If Alice removes Bob from her space's reader list, trailfeed must stop returning her activities and routes to him on later requests. The app also keeps a local denial if it cannot confirm that the remote membership change succeeded. Removing Bob's access does not erase records from the daemon's archive or retract data that he already received.

These are access controls, not end-to-end encryption. The PDS, space authority, app host, and daemon host can read the data.

## Know when data is ready and how to recover

A successful PDS write, completed source import, and updated app projection describe different progress. Read the private `GET /xrpc/network.bsky.jetstream.spaces.getStatus` endpoint for source progress. Track the app consumer's committed cursor and errors separately.

| Signal | What it establishes | What remains |
| --- | --- | --- |
| `notifySpaceAvailable` succeeds | The daemon accepted a discovery hint. | The daemon must read the catalogue, obtain authorization, and import records. |
| Source `complete` is true | Default mode imported current state, or the space was deleted. | The app must apply the events. This flag does not establish current access. |
| The app commits an event and its cursor | The local view includes that event's effect. | Later source writes can still be pending. A connected socket alone does not establish readiness. |

Default mode imports existing records before following later changes. With `--relay-only`, the daemon omits that import. In that mode, source `complete` means notification registration succeeded, or the space was deleted. Do not use relay-only mode when the app needs a space's existing records.

Keep the app's sessions, catalogue, and projection durable, along with the daemon's archive directory. A stream cursor identifies a position in one archive. Bind saved progress to `archiveId` from status. If that identity changes, rebuild the record projection from the replacement archive.

Consumers must tolerate repeated changes and process lifecycle events alongside record writes. A scoped `sync` replaces one author's state in one space. `repoRemoved` removes that author's records from that space, while `spaceDeleted` removes the whole space. Account events can affect an author's records across all spaces.

Deactivation hides an author's contributions without treating them as deleted. After reactivation, archive replay can be necessary to recover records that were hidden when the consumer passed them. Keep the affected data hidden until recovery completes. See the [lifecycle rules](JETSTREAM_SPACES_APP_GUIDE.md#7-consume-the-private-archive-into-a-projection) and [recovery guide](JETSTREAM_SPACES_APP_GUIDE.md#8-recover-visibility-without-losing-private-data).

If the app loses its eligible OAuth grants, imports and updates can stall. A credential already held by the daemon can remain usable until expiry. Authorization failure does not delete the space or its archived records, and retained records do not establish a viewer's current permission.

## When data is removed

The app removes projected records when its consumer applies the relevant event and commits the local transaction. The daemon removes archived record data according to the trigger below. Neither step deletes records on the PDS for the app.

| Trigger | App projection | Daemon archive |
| --- | --- | --- |
| A verified record deletion from the PDS | Remove the record when the delete event is applied. | Remove its older record values during background compaction. |
| Catalogue reconciliation withdraws a space, or the authority's inventory withdraws an author | Apply each `repoRemoved` to that author in that space. | Remove the older scoped records during background compaction. The PDS records remain. |
| The current authority returns `SpaceDeleted` after a deletion hint | Remove the space's records when `spaceDeleted` is applied. | Purge that space's record data while applying the confirmed deletion. |
| The daemon confirms an account deletion | Remove that author's records across spaces when the deleted-account event is applied. | Purge that author's record data across spaces while applying the deletion. |

When withdrawing a space, remove its app-owned metadata without waiting for stream events. A space with no imported authors emits no withdrawal event.

Compaction rewrites archive files to remove older record data. Its default interval is one hour, and a slow or failed pass can delay cleanup. Confirmed account and space deletions trigger a purge without waiting for that interval. The daemon blocks archive serving until that purge completes successfully.

Revoking a reader's access, losing an OAuth grant, or deactivating an account does not delete the daemon's retained record data. The app must still stop serving data when viewer access or author visibility no longer permits it. Copies that a viewer already received remain outside these controls.

## What to keep in mind for your own app

Trailfeed uses owner-only writes and authorizes background synchronization through the space owner's saved session. Those are choices made by the demo, not requirements that jetstream-spaces imposes on every app.

| Mistake | What to do instead |
| --- | --- |
| Assume `notifySpaceAvailable` means that a space is fully imported | The hint only prompts jetstream-spaces to check the catalogue. Existing records still need to be fetched and delivered to the app. |
| Update local record tables as soon as a PDS write succeeds | Let incoming events maintain those tables, so writes and archive replay use the same path. |
| Treat a synchronized record as permission to show it to a viewer | Check the viewer's current read access before returning the data. |
| Key records only by author and record path | Include the space in `(space, authorDid, collection, rkey)`. An author can use the same record path in different spaces. |
| Resume from an old stream cursor after replacing the daemon archive | A cursor is a position in one archive's event history. Replay the replacement archive to rebuild the local record view instead of reusing the old position. |
| Process only record creates and updates | Handle deletions and space and account lifecycle events too, so the app does not keep showing content that is no longer available. |

For a persistent database view, save the applied changes and stream progress in the same transaction. After a restart, the consumer can resume from the last committed position without skipping records. A connected WebSocket alone does not prove that the app processed all existing records.

## Further reading

For a first integration, follow the [app development guide](JETSTREAM_SPACES_APP_GUIDE.md) through catalogue registration, fresh delegation, and initial import. Then exercise a PDS write, a deletion, a consumer restart, and loss of viewer access. Its [failure-path checklist](JETSTREAM_SPACES_APP_GUIDE.md#11-report-progress-and-test-failure-paths) covers the remaining cases before deployment.

The [app WebSocket protocol](APP_WEBSOCKET_PROTOCOL.md) defines the control connection for clients in any language. The [Spaces proposal](https://github.com/bluesky-social/proposals/tree/main/0016-permissioned-data) supplies protocol context. Use the [trailfeed README](../demo/trailfeed/README.md) to run the demo or configure its deployment.
