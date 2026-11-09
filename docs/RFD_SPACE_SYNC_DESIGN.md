# RFD: App-scoped event consumption with space-sync

Status: Draft for discussion.

Scope: The current design, its tradeoffs, and earlier architectural choices.

## 1. Summary

space-sync is a background service for consuming events from the protected spaces an app uses. The app supplies a catalogue of those spaces and fresh authorization to read them. space-sync discovers and verifies their records, then combines the results into a private, replayable, Jetstream-shaped event stream. Maintaining a database projection, a local view derived from the records, is one use of that stream.

The boundary separates synchronization mechanics from product policy. The daemon handles writer discovery, credential acquisition, verified reads, initial imports, and later updates. The app retains OAuth sessions, user-facing writes, membership decisions, viewer authorization, and any query model it builds from the events.

## 2. Problem

Public atproto gives apps a common way to consume public repository events, but a public firehose subscription does not carry protected space records. An app needs an authorized path to those records and a way to keep up with changes.

An app can read a protected record directly from its Personal Data Server (PDS). That is sufficient for some request-driven features. A read alone does not build a local view across many spaces or maintain it after the request ends.

Without a shared synchronization component, each app that needs such a view must implement the same work:

- Select the spaces that belong in its backend view.
- Obtain and renew credentials through eligible user consent.
- Discover writers and fetch their existing records.
- Authenticate reads and verify returned records.
- Receive notifications and reconcile missed changes.
- Retain events for replay after consumer interruptions.
- Carry account and space lifecycle changes into local state.

The aim is to build space-sync as a daemon that handles these synchronization mechanics for an app. The app still decides which spaces belong in its product and what it can do with their data. Its user sessions and product policy stay in the app.

## 3. Goals

The primary goal is app-scoped event consumption: the app selects the spaces to follow and consumes their authorized records through one stream.

The following mechanisms support that division of responsibility:

| Goal | Design mechanism |
| --- | --- |
| Use the app's existing user consent | The app obtains fresh delegations through its saved OAuth sessions. |
| Support existing state and later changes | The default initial import, signed notifications, and periodic reconciliation feed the same archive. |
| Support local queries across spaces | The private, Jetstream-shaped stream carries scoped records from which the app can build a projection. |
| Recover after app interruption | Archive replay lets the app resume, with projection changes and progress committed together. |
| Keep product rules in the app | The app selects the catalogue and eligible grants, performs writes, manages membership, and authorizes serving. |
| Keep protected data off public integration endpoints | Control and archive routes share a private listener; only DID discovery and signed callbacks are public. |

The long-term goal is to merge space-sync with Jetstream and unify their client libraries. The current implementation is a separate daemon with its own private archive.

These goals do not establish a throughput target, latency bound, or service-level commitment. The current source includes concurrency limits, status reporting, logs, and metrics, but their presence is not evidence of production capacity.

## 4. Non-goals

space-sync does not replace the app's OAuth runtime, database, or viewer access policy. The app still creates spaces and writes product records through PDS APIs; the daemon synchronizes the resulting records.

The current design also excludes the following capabilities:

- Global discovery or indexing of every protected space.
- A public or browser-facing archive API.
- Blob storage or a backup of protected blob content.
- Exactly-once delivery or a complete history of mutations before enrollment.
- Multi-app tenancy through one daemon control connection.
- Cross-process coordination of an app's OAuth refresh or access locks.

Initial backfill imports the records that exist at enrollment, not a complete history of earlier mutations. Retaining those records in an archive does not imply indefinite permission to read upstream data. Upstream credential validity and the app's permission to serve retained data remain separate concerns.

## 5. Architecture

The app uses separate control and event clients to connect to the daemon. The `/app` control WebSocket carries daemon requests for catalogue pages and authorization proofs, plus app enrollment hints. The event client downloads archive data over HTTP and consumes live events over a separate WebSocket. Both clients use the same private `--listen` root, which defaults to `127.0.0.1:3002`. The diagram shows an app that uses the events to maintain a local projection.

A space authority, the service that controls access to a space, sends signed callbacks directly to the daemon. These callbacks and public DID discovery use `--notification-listen`, which defaults to `:3004`, rather than the private listener. The daemon separately consumes public account events to track lifecycle state; that account stream does not supply protected record contents.

```mermaid
flowchart TB
    subgraph AppHost[App]
        OAuth[Saved OAuth sessions and grant policy]
        Catalogue[Managed space catalogue]
        Projection[Local projection and viewer policy]
    end
    subgraph SyncHost[space-sync]
        Control[Private app control]
        Source[Credential and synchronization workers]
        Archive[Private event archive]
        Notify[Public signed callback receiver]
    end
    PDS[PDSes]
    Authority[Space authorities]
    Accounts[Public account Jetstream]

    Catalogue <-->|Catalogue requests| Control
    OAuth <-->|Fresh authorization proofs| Control
    Control <--> Source
    Source <-->|Credential exchange and writer discovery| Authority
    Source <-->|Authenticated record reads| PDS
    Authority -->|Signed change notifications| Notify
    Notify --> Source
    Accounts -->|Account lifecycle events| Source
    Source --> Archive
    Archive -->|Replay and live scoped events| Projection
    OAuth -->|App writes and protected blob reads| PDS
```

Go apps can use [`appclient`](https://github.com/bluesky-social/space-sync/tree/main/appclient) and the public [`protocol`](https://github.com/bluesky-social/space-sync/tree/main/protocol) package for control traffic. Apps in other languages implement the same [WebSocket contract](https://github.com/bluesky-social/space-sync/blob/main/docs/APP_WEBSOCKET_PROTOCOL.md). Neither the control protocol nor event consumption requires the app to be written in Go.

## 6. Design decisions and rationale

### 6.1. Let the app define the catalogue

The catalogue is the app's list of spaces that the daemon is allowed to follow. The daemon requests it as a consistent, paginated snapshot, so every page describes the same selection. A new-space hint can bring discovery forward, but it does not enroll a space that is absent from the catalogue. Periodic reconciliation discovers catalogue changes even when hints are missed.

This makes enrollment an app decision rather than an inference from credential availability. A catalogue entry means that the app wants a space synchronized. A usable credential means that the daemon can currently read it. Neither a failed authorization request nor catalogue membership proves whether the authority deleted the space.

The tradeoff is that the app must provide an integration backend, maintain a consistent catalogue, and decide when a space enters or leaves its product. See [`appclient/catalogue.go`](https://github.com/bluesky-social/space-sync/blob/main/appclient/catalogue.go) and [`spacesync/catalogue.go`](https://github.com/bluesky-social/space-sync/blob/main/spacesync/catalogue.go).

### 6.2. Delegate credential acquisition without exporting OAuth sessions

space-sync sends `getAuthorization` to the app for a space in the catalogue. The app uses an eligible saved OAuth session to obtain a fresh delegation and replies with `delegationToken` and `grantId`. A confidential client also includes a fresh `clientAttestation` for the space authority. space-sync uses that response to acquire its own read credential, then reads the records directly from PDSes.

OAuth access tokens, refresh tokens, DPoP keys, and private client keys stay in the app. The app returns the proofs needed to acquire a credential, not its OAuth session or a credential-signing key. space-sync holds the resulting space credential and its own key for protected reads.

This limits the secrets that cross the integration boundary. The daemon remains trusted because it can read protected records and holds usable space credentials. The app must reject work based on obsolete consent. A grant generation combines the consent identifier and internal version for an authorization attempt. The app captures it before remote work. Logout, replacement consent, or changed scope can invalidate that work.

Before responding, the app rechecks the grant generation, granted scope, and exact catalogue membership under a policy guard. That guard must prevent local policy changes from racing the final decision and must remain held through serialization and the synchronous response write. A disconnected or timed-out request requires a fresh proof. The app must not replay the previous response.

See [`appclient/client.go`](https://github.com/bluesky-social/space-sync/blob/main/appclient/client.go), [`spacesync/authorization.go`](https://github.com/bluesky-social/space-sync/blob/main/spacesync/authorization.go), and [`spacesync/worker.go`](https://github.com/bluesky-social/space-sync/blob/main/spacesync/worker.go) for the two sides of this boundary.

### 6.3. Use an app-initiated, bidirectional control WebSocket

space-sync hosts the `/app` control WebSocket. The app connects using the broker secret, a shared authentication secret, and the `spacesync.app.v1` subprotocol. On that connection, the daemon requests catalogue pages and fresh authorization, while the app sends `notifySpaceAvailable` hints about new spaces.

The app answers catalogue and authorization requests on this connection. Write and space-deletion notifications go directly to space-sync's public receiver. Section 10 records the app-hosted HTTP integration that preceded this design.

The tradeoff is a stateful transport. Clients must route responses to concurrent requests, enforce message bounds and deadlines, propagate cancellation, and discard connection-specific work on reconnect. Neither pending requests nor authorization proofs transfer to a replacement connection.

The daemon currently accepts one active app connection, so this is a pairing between an app and a daemon, not a shared multi-tenant control service. The [control protocol](https://github.com/bluesky-social/space-sync/blob/main/docs/APP_WEBSOCKET_PROTOCOL.md) specifies these rules, and [`spacesync/app_broker.go`](https://github.com/bluesky-social/space-sync/blob/main/spacesync/app_broker.go) implements the daemon side.

### 6.4. Give the daemon its own notification identity

The daemon derives a fixed `did:web` service identity from its configured public HTTPS origin. It serves that identity's DID document and receives `notifyWrite` and `notifySpaceDeleted` callbacks directly from authorities. The app neither authenticates nor relays those callbacks.

The receiver verifies the sending authority, the audience identifying this daemon, and the callback method covered by the signature. It then journals an accepted receipt before returning success. Success means that the daemon accepted the notification, not that it already fetched the affected records or that an app consumer applied them.

Keeping the receiver beside synchronization state avoids making the app an authenticated forwarding service. In exchange, deployment must provide stable public HTTPS routing for the DID document and two callback routes. The private broker secret cannot substitute for authority signatures on those public routes.

See [`spacesync/notification_identity.go`](https://github.com/bluesky-social/space-sync/blob/main/spacesync/notification_identity.go), [`spacesync/receiver.go`](https://github.com/bluesky-social/space-sync/blob/main/spacesync/receiver.go), and [`cmd/space-sync/main.go`](https://github.com/bluesky-social/space-sync/blob/main/cmd/space-sync/main.go) for identity, receipt handling, and listener setup.

### 6.5. Combine imported state and live changes in the archive

In the default synchronization mode, the daemon discovers writers and imports their existing records. Signed notifications prompt further synchronization, and periodic inventories reconcile upstream state to recover missed changes.

The Spaces source verifies protected reads and records before adding events to space-sync's private archive. Each scoped event retains both its space and its author, so a consumer can distinguish records by the same author in different spaces. Record events and lifecycle events then reach consumers through the same archive and live-delivery path.

space-sync embeds Jetstream's archive engine and extends its exposed contract for Spaces. It runs a private archive for replay and live delivery. Consumers need the space identity and lifecycle support described in §6.5.1.

Delivery is at least once, not exactly once. Ordinary live events can become visible before the archive makes them durable, so recovery can deliver the same state again under a different sequence number. Apps must tolerate those repeats without duplicating product effects. A projection consumer must commit its data changes and checkpoint together so its saved progress describes effects it actually applied.

See [`spacesync/repo.go`](https://github.com/bluesky-social/space-sync/blob/main/spacesync/repo.go), [`spacesync/worker.go`](https://github.com/bluesky-social/space-sync/blob/main/spacesync/worker.go), and the [projection contract](https://github.com/bluesky-social/space-sync/blob/main/docs/SPACE_SYNC_APP_GUIDE.md#7-consume-the-private-archive-into-a-projection).

#### 6.5.1. Extend the Jetstream contract for Spaces

The public API uses `network.bsky.jetstream.*`. The Spaces API uses `network.bsky.jetstream.spaces.*` and adds space identity and scoped lifecycle events. Separate routes let the contracts coexist in a future merged Jetstream binary. Both use the same event payload family and share archive and client code.

Each record retains its original author and gains a `space` field. Its full identity is `(space, DID, collection, rkey)`. A scoped sync resets only `(space, DID)`. The `scope` event kind carries `repoRemoved` for one repository in a space and `spaceDeleted` for an entire space. Archive replay and live delivery preserve these actions, so consumers can apply them after an interruption. Public account and identity events remain metadata about the author across spaces.

The archive codec stores space identity and lifecycle events alongside records. Snapshot planning and filtering preserve space-wide deletion markers even when the consumer selects particular authors. The extended codec also supports longer collection names and record keys. The [event schema](https://github.com/bluesky-social/space-sync/blob/main/third_party/jetstream/lexicons/network/bsky/jetstream/subscribeEvents.json) and [archive format](https://github.com/bluesky-social/space-sync/blob/main/third_party/jetstream/segment/doc.go) define these details.

The Spaces source submits verified records and source metadata through the exported [`archive.Upstream`](https://github.com/bluesky-social/space-sync/blob/main/third_party/jetstream/archive/archive.go) and [`Sink.Apply`](https://github.com/bluesky-social/space-sync/blob/main/third_party/jetstream/archive/sink.go) interfaces. Jetstream handles sequencing, storage, replay, and compaction. Source metadata that certifies durable progress waits for its backing archive data to become durable.

Go consumers select the Spaces contract with `jetstream.WithSpaces()`. A fixed provider supplies its routes and wire rules to the shared replay engine. Downloads, decoding, batching, compression, and recovery use the same implementation as public Jetstream. Consumers must include space in database keys and apply the lifecycle actions. The aggregate API serves all managed spaces without a per-space selector.

This checkout vendors the extended Jetstream implementation through [`go.mod`](https://github.com/bluesky-social/space-sync/blob/main/go.mod). The [subtree README](https://github.com/bluesky-social/space-sync/blob/main/third_party/jetstream/README.md#indigo-source-subtree) records its revision and changes. The [app guide](https://github.com/bluesky-social/space-sync/blob/main/docs/SPACE_SYNC_APP_GUIDE.md#7-consume-the-private-archive-into-a-projection) documents the wire fields and compatible clients.

### 6.6. Keep serving policy in the app

The archive combines data from every managed space, while a viewer can have access to only a subset. The app must check current membership and account visibility before serving results. This keeps the event service independent of a particular feed, sharing model, or retention policy.

space-sync does not manage blobs. It carries blob references in records, while apps handle blob reads and access control.

## 7. End-to-end event path

For an app that maintains a local database, a successful write follows the path below. The app writes through the user's PDS, not through the daemon or directly into its projection. The authority's callback prompts synchronization, and the daemon fetches and verifies the resulting state before returning events through the archive. The app then applies those events and its current viewer policy before serving the local result.

```mermaid
sequenceDiagram
    participant App
    participant PDS
    participant Authority as Space authority
    participant Sync as space-sync
    participant DB as App database

    App->>PDS: Write a product record through user OAuth
    PDS-->>App: Accept the write
    Authority->>Sync: Signed notification
    Sync->>App: Request fresh authorization when needed
    App-->>Sync: Fresh delegation and grant identity
    Sync->>Authority: Obtain or renew a bound credential
    Sync->>PDS: Fetch and verify record state
    Sync->>Sync: Submit scoped events to the archive
    Sync-->>App: Replay or live event
    App->>DB: Commit the event's effects and checkpoint
    Note over App,DB: Apply current viewer policy before serving the result
```

The diagram shows a successful path, not a global ordering guarantee across PDSes. In particular, the authority callback can overlap the PDS write response. If a remote operation times out, it can still take effect. A lagging local projection is not proof that the write failed.

## 8. Correctness and failure model

Correct recovery depends on keeping three kinds of state separate. Source progress describes what the daemon imported from upstream and retained in the archive. Consumer progress describes what the app applied from that archive. Viewer policy determines which of the retained results the app can return now. Advancing one does not establish the others.

| Condition | Required interpretation |
| --- | --- |
| New-space hint succeeds | The daemon durably accepted the hint, but catalogue membership and import are still separate steps. |
| Callback returns success | The daemon accepted a receipt; the app's projection can still lag behind the notified change. |
| Authorization acquisition fails | Report the access or availability failure without interpreting it as space deletion. |
| A grant is replaced or logged out | Reject stale app-side work, but do not promise immediate invalidation of every space credential already issued. |
| A record repeats | Apply the state without duplicate product effects, including when the repeat has a different sequence number. |
| A scoped reset or repository removal arrives | Change only the affected `(space, DID)`, not every record by that account across spaces. |
| An account becomes inactive | Enforce the account lifecycle policy without equating temporary inactivity with confirmed deletion. |
| An account reactivates | Recover the required retained history before lifting any visibility fence that blocks serving it. |
| The archive identity changes | Bind progress to the new archive rather than reusing a checkpoint from the old one. |
| Local persistence or protocol data is corrupt | Stop and report the failure. Do not advance progress past data that could not be applied. |

Reactivation requires more than processing the new account event. Retained records can keep their earlier sequence numbers while a consumer advances past them during account inactivity. If those records are missing from the local view, the later lifecycle event does not replay them or reconstruct their rows.

The app therefore needs an explicit recovery policy and, when required, a visibility fence that blocks serving until recovery succeeds. One approach is a shadow replay: rebuild retained records in a disposable projection, then replace the affected serving state after recovery completes. This replay repairs product data, not OAuth grants or catalogue ownership. Those stores are not interchangeable, and a projection rebuild must not replace the app's consent or enrollment state.

## 9. Security and operational boundaries

The app, daemon, PDS, and authority are trusted with the data they handle. Access control limits who can request that data. It does not provide end-to-end encryption against these operators. Archive files, OAuth storage, keys, and backups must therefore be protected as private data.

The app control, archive, status, and optional debug listeners must remain reachable only by trusted backends. Deployment network controls must preserve that boundary across hosts, containers, or a service mesh. Only the DID document and the two callback paths belong on the daemon's public interface. The [deployment reference](https://github.com/bluesky-social/space-sync/blob/main/README.md#run) and [`localnet`](https://github.com/bluesky-social/space-sync/tree/main/localnet) describe the current listener and Go control-client address restrictions.

Operators and apps also need to distinguish what each operational signal establishes:

- Listener health establishes that HTTP is serving, not that synchronization is current.
- App connection state establishes that control requests can cross the WebSocket, not that an event consumer applied records.
- Source status describes catalogue discovery, import, authorization, and upstream errors.
- Account stream state describes ingestion of public lifecycle events.
- The app's checkpoint and recovery state describe its local projection.
- Viewer authorization determines whether the app can return a particular response.

Spaces status is part of the Jetstream API family at `/xrpc/network.bsky.jetstream.spaces.getStatus`. It adds catalogue, authorization, account-stream, and per-space import state to the shared archive APIs. Public Jetstream's `getImportStatus` reports timestamp-import jobs, which have a different lifecycle. The [Spaces status schema](https://github.com/bluesky-social/space-sync/blob/main/lexicons/network/bsky/jetstream/spaces/getStatus.json) defines these fields. Metrics remain on the optional debug listener. Neither status nor metrics replaces the app's serving decision.

## 10. Approaches we tried and replaced

The design moved from operator-managed reader accounts and app-hosted HTTP routes to user delegation and connections hosted by space-sync. The changes below explain the earlier limitations and the choices that replaced them.

### 10.1. From a reader service account to user delegation

The earlier prototype used a dedicated reader service account that the app operator granted special read access. That gave the syncer a stable identity for background reads. However, an independently operated syncer needed the original app developer to admit another backend account. An ordinary reader's existing access was insufficient to start that syncer.

The [delegated design introduced in October 2026](https://github.com/bluesky-social/space-sync/commit/7718639a1c570badb2493049cd8f0b28db93788d) replaced special backend admission with the reader's OAuth consent. The app obtains a delegation through an eligible user's saved session, and the daemon exchanges it for a read credential. The authority still checks the user's access and the space's app policy. The lesson is to derive synchronization authority from existing user access rather than require an operator exception for each new app.

### 10.2. App-specific HTTP handlers, then an appserver SDK

The first app integration put catalogue, authorization, and notification forwarding into the app's own HTTP handlers. This fitted an ordinary web app, but mixed protocol work with its database and consent policy. Each integration needed the same pagination, proof handling, signature checks, and forwarding code.

The [October 26 SDK extraction](https://github.com/bluesky-social/space-sync/commit/4c774880b20c1e0e288257d1579738e9830b491b) moved those mechanics into `appserver`. Apps supplied separate catalogue and authorizer adapters. The [October 29 Backend change](https://github.com/bluesky-social/space-sync/commit/9ae46bef255a04ac4d044129b89bbce47fc5b14f) gathered their app-owned dependencies behind one interface. This reduced duplicated handlers, but retained the HTTP deployment requirements described next. Extracting an SDK solved code reuse before it solved the integration boundary.

### 10.3. Four app-hosted endpoints and a notification relay

The HTTP design used the app's existing public identity to receive authority callbacks. The daemon fetched the catalogue and fresh proofs from private app routes. This avoided giving the daemon its own public origin, but made each app host four integration routes:

| Route | App responsibility |
| --- | --- |
| `GET /xrpc/network.bsky.spacesync.listManagedSpaces` | Return the catalogue. |
| `POST /xrpc/network.bsky.spacesync.getAuthorization` | Return fresh authorization proofs. |
| `POST /xrpc/com.atproto.space.notifyWrite` | Authenticate and forward write notifications. |
| `POST /xrpc/com.atproto.space.notifySpaceDeleted` | Authenticate and forward deletion notifications. |

Each app published a notification service in its DID document and maintained public and private routing. Notifications passed through the app before reaching the synchronization workers, so an unavailable relay interrupted delivery. The SDK reduced handler code but left this extra network dependency in place.

The [October 29 WebSocket cutover](https://github.com/bluesky-social/space-sync/commit/50aba364c239138ab414981b91d10f2ea67961c5) moved control to the `/app` WebSocket hosted by space-sync. The app opens that connection as a client and answers the daemon's catalogue and authorization requests. Authority callbacks now go directly to the daemon, which publishes its own notification identity. Go apps use `appclient` for the control connection. This reduces app integration work at the cost of a stateful connection and a public daemon origin. Callback ownership now follows the service that consumes the notifications.

### 10.4. Separate private listeners for control and events

The WebSocket cutover initially placed `/app` on `--app-listen`, separate from the archive and event listener. This gave the new control transport its own listener, but both listeners served the same trusted app backend. Deployments needed another port and another URL without gaining a different trust boundary.

The [November 3 listener consolidation](https://github.com/bluesky-social/space-sync/commit/8d0915f25fe99d5aa3928d368ac9223a3c86f1a1) moved control, archive, events, and status under `--listen`. It removed `--app-listen` and the demo's app-only URL setting. Public authority callbacks retained a separate listener because they cross a different trust boundary. Distinct protocols need distinct paths and clients, but do not necessarily need distinct private listeners.

### 10.5. Spaces on public Jetstream route names

The first implementation extended the existing Jetstream schemas and served Spaces through the public route family. This reused clients, replay, storage, and codecs while the scoped event contract took shape. However, route names no longer distinguished public repository events from an aggregate protected stream. A future combined binary needed both contracts to coexist.

The [November 6 route split](https://github.com/bluesky-social/space-sync/commit/1df802f009653605611ffc928f719916297e5e3e) introduced `network.bsky.jetstream.spaces.*` and explicit client selection. Public Jetstream retained `network.bsky.jetstream.*`. Payload definitions and implementation code remained shared. Separating the API names clarified the contract without duplicating the archive engine or merging protected and public storage.

### 10.6. Capability negotiation and mode checks inside the client

The earlier client called `getCapabilities` to select a contract and supported an optional legacy live fallback. Negotiated versions, supported formats, and endpoint choices then flowed through planning, downloads, and live delivery. This supported servers with different capabilities, but spread contract selection across the shared replay implementation. The route split made explicit contract selection available at construction time.

The [November 9 provider refactor](https://github.com/bluesky-social/space-sync/commit/ce4b0448a9d930cd5737ef63fefea251738a1f9c) replaced negotiation and fallback with fixed public and Spaces providers. Each provider supplies its wire contract to one shared replay engine. Both retain common downloads, decoding, batching, and recovery. Callers now choose a compatible endpoint explicitly. The lesson is to keep contract differences at the transport boundary while sharing the synchronization algorithm.

## 11. Tradeoffs of the current design

The current design adds a service and a protected archive so apps can share synchronization mechanics. The app still operates its OAuth store, consumes events correctly, maintains any projection it needs, and authorizes responses. A request-driven app that needs no local index can instead read its PDS directly and avoid that operating cost.

The daemon depends on the app for fresh authorization, and the app depends on the daemon for synchronized events. Delegation keeps OAuth sessions in the app but does not remove this availability dependency. The private aggregate stream also leaves viewer policy with the app. Replay supports recovery, but retained data does not establish current permission to serve it.

## 12. References

The [app WebSocket protocol](https://github.com/bluesky-social/space-sync/blob/main/docs/APP_WEBSOCKET_PROTOCOL.md) specifies control framing, authentication, concurrency, and reconnect behavior. The [app development guide](https://github.com/bluesky-social/space-sync/blob/main/docs/SPACE_SYNC_APP_GUIDE.md) explains the grant, projection, lifecycle, and serving obligations that apps retain. The [trailfeed walkthrough](https://github.com/bluesky-social/space-sync/blob/main/docs/HOW_SPACE_SYNC_FITS.md) shows how those responsibilities fit together in the maintained demo.

For the daemon implementation, start with [`spacesync/manager.go`](https://github.com/bluesky-social/space-sync/blob/main/spacesync/manager.go), [`spacesync/worker.go`](https://github.com/bluesky-social/space-sync/blob/main/spacesync/worker.go), and [`spacesync/repo.go`](https://github.com/bluesky-social/space-sync/blob/main/spacesync/repo.go). [`spacesync/receiver.go`](https://github.com/bluesky-social/space-sync/blob/main/spacesync/receiver.go) handles public callbacks, while [`appclient/client.go`](https://github.com/bluesky-social/space-sync/blob/main/appclient/client.go) implements the app-facing Go control client.
