# How space-sync fits into your app

space-sync turns records from protected AT Protocol Spaces into a private stream of events. Your app tells it which spaces to follow and supplies permission to read them. space-sync imports existing records and streams later changes, so your app does not have to read each space separately to stay current.

Your app can use those events to maintain a database, but the stream is not tied to a database or a particular kind of app. This guide uses the [trailfeed demo](../demo/trailfeed/README.md) to show one integration: a private activity app that combines activities and cheers from different users' spaces.

This guide assumes familiarity with public atproto and access to a Spaces-enabled PDS. It focuses on how the app and space-sync work together, rather than the demo's frontend or deployment.

## How the app and space-sync split the work

Your app handles login, space membership, and writes through users' PDSes. space-sync reads the spaces that your app authorizes and delivers their records through its event stream. The app then decides how to use those records and who can see the result.

In trailfeed, the integration has four parts:

| App responsibility | Trailfeed implementation |
| --- | --- |
| Tell space-sync which spaces to follow and authorize its reads | [`sync.go`](../demo/trailfeed/sync.go) connects the app's saved OAuth sessions and space catalogue to space-sync. |
| Write activities and cheers to the user's PDS | [`activities.go`](../demo/trailfeed/activities.go) and [`cheers.go`](../demo/trailfeed/cheers.go) create and delete the records. |
| Build a local view from incoming events | [`projection.go`](../demo/trailfeed/projection.go) applies the events to SQLite and saves stream progress. |
| Check each viewer's access before serving data | [`web.go`](../demo/trailfeed/web.go) and [`spaces.go`](../demo/trailfeed/spaces.go) enforce the current sharing rules. |

The local view lets trailfeed query activities and cheer counts together. space-sync keeps the underlying records current, but does not build the activity list or decide which activities a viewer can read.

## Why not read directly from the PDS?

A direct read can be enough when your app needs one record from one space. If it needs records from many spaces, it also needs a way to discover existing records and follow later writes and deletions. The public atproto firehose does not carry these protected records.

Without space-sync, the app must contact the services for each space, obtain read credentials, fetch and verify records, and keep up with changes. space-sync handles that process and combines the results into one private, Jetstream-shaped event stream. The stream supports replay of archived records as well as live updates.

## The example: Alice's activity and Bob's cheer

Alice and Bob each sign in to trailfeed with their Atmosphere accounts, and the app sets up a protected space for each of them. Alice adds Bob as a reader of her space, so he can view her activities but cannot write records there.

Alice uploads a ride. Its activity record and original route file live on her PDS. Bob cheers the ride, which creates a record in Bob's own space that references Alice's activity.

space-sync delivers both records to the app. Trailfeed stores them in SQLite and joins the cheer to the activity when it builds the viewer's activity list. Here, an activity list is a page in the app, not an atproto feed generator.

| Record | Where it lives | How trailfeed uses it |
| --- | --- | --- |
| Alice's activity | Alice's space | Shows an activity card with its summary and route reference. |
| Bob's cheer | Bob's space | Adds to the activity's cheer count and records Bob's cheer state. |

This gives the app a queryable view across spaces without fetching every activity and cheer from the PDS for each page request.

## Two connections, one private listener

The app opens two private WebSocket connections to the same space-sync address, using a different path for each protocol. One handles coordination and authorization. The other carries record events. Both use the daemon's private `--listen` address, which defaults to `127.0.0.1:3002`.

| Connection | WebSocket endpoint in the demo | Purpose |
| --- | --- | --- |
| App control | `ws://127.0.0.1:3002/app` | space-sync requests the app's list of spaces and fresh read authorization. The app sends hints about newly registered spaces. |
| Event stream | `ws://127.0.0.1:3002/xrpc/network.bsky.jetstream.spaces.subscribeEvents` | The app's consumer receives archived records and live events using the fixed Spaces protocol 2 contract. |

Record events do not travel over the control WebSocket. In trailfeed, a separate consumer reads the event stream and updates SQLite.

Separately, space-sync exposes a public HTTP listener for callbacks from the space authority, the service that controls access to a space. The authority uses it to notify space-sync about writes and space deletions. These notifications go directly to space-sync, not through either app WebSocket.

Go apps can use [`appclient`](../appclient) for the control connection. The app supplies a backend with two methods:

```go
ListManagedSpaces(context.Context) ([]syntax.SpaceRef, error)
Authorize(context.Context, appclient.AuthorizationRequest, func(appclient.Authorization) error) error
```

`ListManagedSpaces` returns the spaces that the app wants space-sync to follow. `Authorize` uses the app's saved sessions to provide fresh read authorization for a requested space. Trailfeed runs this client alongside its event consumer and HTTP server, as shown in [`main.go`](../demo/trailfeed/main.go).

For another language, implement the [app WebSocket protocol](APP_WEBSOCKET_PROTOCOL.md) in your backend. The event consumer is a separate client and needs support for Spaces events, not just public Jetstream records.

## Register a space and authorize synchronization

When Alice signs in to trailfeed, she authorizes the app through OAuth with her Atmosphere account. Trailfeed saves her session and creates a protected space, or adopts an existing compatible one.

The app adds Alice's space to its catalogue, the saved list of spaces that it wants space-sync to follow. It then sends `notifySpaceAvailable` over the control connection to prompt space-sync to check the new space. If that hint is lost, space-sync still discovers the space when it next reads the catalogue.

space-sync asks the app for read authorization for Alice's space. The app uses her saved session to provide a fresh, short-lived delegation, which lets space-sync obtain its own read credential. OAuth access tokens, refresh tokens, and private client keys stay in the app.

```mermaid
sequenceDiagram
    actor Alice
    participant App as Trailfeed app
    participant PDS as Alice's PDS
    participant Sync as space-sync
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

When Bob signs in, trailfeed adds Bob's own space to the same catalogue. Alice adding Bob as a reader is a separate action: it changes who can read Alice's space, not which spaces the app asks space-sync to follow.

The app remains responsible for deciding whether it can authorize synchronization. It must refuse a request if the saved consent or read permission is no longer valid. The [app development guide](SPACE_SYNC_APP_GUIDE.md#5-implement-the-authorization-provider) covers grant selection and the checks required before returning authorization.

To stop following a space, remove it from the catalogue and change the catalogue revision. The next full catalogue reconciliation applies the withdrawal. See [removing and re-adding a space](SPACE_SYNC_APP_GUIDE.md#removing-and-re-adding-a-space) for timing and event behavior.

## An activity write returns through the event stream

When Alice uploads an activity, the app writes to her PDS rather than directly to its local activity table. It uploads the original route file as a blob, then creates an activity record containing the blob reference and activity summary.

```mermaid
sequenceDiagram
    actor Alice
    participant App as Trailfeed app
    participant PDS as Alice's PDS
    participant Authority as Space authority
    participant Sync as space-sync

    Alice->>App: Upload an activity
    App->>PDS: Upload the original route blob
    PDS-->>App: Blob reference
    App->>PDS: Create the activity record in Alice's space
    PDS-->>App: Record accepted
    App-->>Alice: Upload accepted
    Authority->>Sync: Signed notifyWrite notification
    Sync->>PDS: Fetch and verify changed records
    Sync-->>App: Activity record event over the event stream
    App->>App: Update the local activity view and save stream progress
    Note over App: The activity is available to authorized viewers
```

The PDS write response confirms that the record was stored. Trailfeed's local view changes only when its consumer processes the corresponding event from space-sync. These steps happen asynchronously, so a successful upload does not mean that the local view is already current.

The notification and the record event are different messages. The authority tells space-sync that a write occurred. space-sync then fetches the changed records from the PDS, verifies them, and sends the resulting events to the app over the event WebSocket.

Activity deletion follows the same path. The app deletes the record through Alice's PDS, and its event consumer removes the activity from SQLite when the deletion arrives. space-sync does not upload, edit, or delete activities for the app.

Once the PDS confirms the write, the app can treat the record as saved. space-sync will pick it up and deliver it to the app while synchronization remains authorized and the services are reachable. The app does not need to repeat the write just because its local view is still catching up.

If the write request times out, the app needs to establish whether the PDS stored the record before deciding to retry. An app that chooses and saves the record key before writing can check that exact address on the PDS. Trailfeed currently lets the PDS choose the activity's key, so it cannot resolve a timed-out write by looking up a previously saved address. An empty local activity list does not prove that the write failed.

## A cheer connects records from two spaces

Bob can cheer an activity that he can currently read. The app writes the cheer into Bob's space because it is Bob's contribution, not a change to Alice's activity. The cheer references the activity's full address, including its space, author, collection, and record key.

```mermaid
sequenceDiagram
    actor Bob
    participant App as Trailfeed app
    participant PDS as Bob's PDS
    participant Authority as Space authority
    participant Sync as space-sync

    Bob->>App: Cheer Alice's activity
    App->>Authority: Check Bob's current access to Alice's space
    App->>PDS: Create the cheer in Bob's space
    PDS-->>App: Cheer accepted
    Authority->>Sync: Signed notifyWrite notification for Bob's space
    Sync->>PDS: Fetch and verify Bob's changed records
    Sync-->>App: Cheer record event over the event stream
    App->>App: Update the local cheer view and save stream progress
    Bob->>App: View the activity list
    App->>Authority: Check Bob's current access to the activity spaces
    App->>App: Query visible activities and join synchronized cheers
    App-->>Bob: Alice's activity with its updated cheer count
```

Creating or removing a cheer changes the record on Bob's PDS. Neither action writes directly to the local `cheers` table. The event consumer maintains that table, so replaying the archived records can rebuild it.

Trailfeed shows the same cheer count to everyone who can read the activity, even if they cannot read each cheerer's space. That is trailfeed's policy for information derived from private records, not a permission that space-sync grants. Your app must decide what it can expose from the records it consumes.

## Synchronization permission is not viewer permission

space-sync can read all the spaces that the app authorizes, but a signed-in viewer does not automatically have access to all those records. Keep the combined archive private and check the viewer's current access before returning app data.

For example, before showing Bob an activity from Alice's space, trailfeed checks that he is still allowed to read that space. If it cannot establish his permission, it does not return the activity. Having Alice's record in SQLite is not enough to authorize the response.

Blobs do not pass through space-sync. It delivers the activity record with its blob reference, not the original route file. To display or download the route, the app fetches the blob separately from the PDS and enforces the viewer's access on that path too.

If Alice removes Bob from her space's reader list, trailfeed must stop returning her activities and routes to him on later requests. The app also keeps a local denial if it cannot confirm that the remote membership change succeeded. Removing Bob's access does not erase records from the daemon's archive or retract data that he already received.

These are access controls, not end-to-end encryption. The PDS, space authority, app host, and daemon host can read the data.

## What to keep in mind for your own app

Trailfeed uses owner-only writes and authorizes background synchronization through the space owner's saved session. Those are choices made by the demo, not requirements that space-sync imposes on every app.

| Mistake | What to do instead |
| --- | --- |
| Assume `notifySpaceAvailable` means that a space is fully imported | The hint only prompts space-sync to check the catalogue. Existing records still need to be fetched and delivered to the app. |
| Update local record tables as soon as a PDS write succeeds | Let incoming events maintain those tables, so writes and archive replay use the same path. |
| Treat a synchronized record as permission to show it to a viewer | Check the viewer's current read access before returning the data. |
| Key records only by author and record path | Include the space in `(space, authorDid, collection, rkey)`. An author can use the same record path in different spaces. |
| Resume from an old stream cursor after replacing the daemon archive | A cursor is a position in one archive's event history. Replay the replacement archive to rebuild the local record view instead of reusing the old position. |
| Process only record creates and updates | Handle deletions and space and account lifecycle events too, so the app does not keep showing content that is no longer available. |

For a persistent database view, save the applied changes and stream progress in the same transaction. After a restart, the consumer can resume from the last committed position without skipping records. A connected WebSocket alone does not prove that the app processed all existing records.

## Further reading

The [app development guide](SPACE_SYNC_APP_GUIDE.md) covers the full integration contract, including authorization, initial import status, and consumer recovery. The [app WebSocket protocol](APP_WEBSOCKET_PROTOCOL.md) defines the control connection for clients in any language.

Use the [trailfeed README](../demo/trailfeed/README.md) to run the demo or configure its deployment.
