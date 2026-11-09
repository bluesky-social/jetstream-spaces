# TypeScript appclient

This package connects a server-side Node app to a local space-sync daemon.
It implements the same control protocol as the Go `appclient` package.
It serves catalogue pages and fresh authorization proofs, and sends availability hints.
The app owns membership, OAuth sessions, saved consent, and policy decisions.

The client requires Node 22 or later and uses ESM imports.
It uses `ws` to set the broker header and process WebSocket control frames.
The package is private and is not published to npm.
The [wire protocol](../docs/APP_WEBSOCKET_PROTOCOL.md) defines the connection contract.

## Build and test

Run these commands from `ts`:

```sh
npm ci
npm run build
npm test
```

The build writes JavaScript and TypeScript declarations to `dist`.
Use the package from a local workspace or import `dist/index.js` after building it.
To test against the repository's Go `appwire` implementation, run:

```sh
npm run test:interop
```

The interoperability test requires Go and compiles its fixture in a temporary directory.
It exercises pagination, fresh proofs, and hints through the actual Go peer.

## Connect an app

This example starts a connection with an empty catalogue.
Replace the backend methods with the app's storage and grant provider.

```ts
import { BackendError, Client } from './dist/index.js';
import type { Backend } from './dist/index.js';

const backend: Backend = {
  async listManagedSpaces(signal) {
    signal.throwIfAborted();
    return [];
  },
  async authorize(_request, _respond, signal) {
    signal.throwIfAborted();
    throw new BackendError('NoEligibleGrant');
  },
};

const secret = process.env.SPACE_SYNC_BROKER_SECRET;
if (!secret) throw new Error('Set SPACE_SYNC_BROKER_SECRET');

const client = new Client({
  syncURL: 'http://127.0.0.1:3002',
  brokerSecret: secret,
  backend,
});
const lifetime = new AbortController();
process.once('SIGINT', () => lifetime.abort());
process.once('SIGTERM', () => lifetime.abort());
await client.run(lifetime.signal);
```

Construction validates configuration without opening a connection.
`run(signal)` reconnects until the signal is aborted, then resolves after handler cleanup.
Concurrent `run` calls on one client fail.
Backend methods can overlap at `await` points.
Pass their `AbortSignal` to storage and upstream calls, and stop work when it is aborted.
Shutdown and reconnect wait for active backend calls to finish.

Use an HTTP(S) root with `localhost` or a literal loopback, private, or link-local IP address.
The client appends `/app` and selects `spacesync.app.v1`.
It rejects public targets, credentials in URLs, paths, queries, fragments, and redirects.
It checks resolved localhost addresses before connecting and uses no environment proxy.
Keep the broker secret in the server process.

## Supply authorization

`authorize(request, respond, signal)` receives the exact space reference and a list of excluded consent IDs.
Select a current, unexcluded consent whose granted scope covers whole-space reads.
Capture its ID and version before obtaining fresh delegation and attestation proofs.
Before responding, recheck membership, consent ID, version, and scope under the app's policy guard.
The policy guard coordinates these decisions with logout and consent changes.

Await `respond(value)` while holding that guard, then return.
The promise settles after the socket reports write completion or the write becomes impossible.
Queue acceptance alone does not settle it.
A completed write does not prove that the daemon received or used the proof.

```ts
// Inside backend.authorize, after obtaining fresh proofs:
await policyGuard.runExclusive(async () => {
  signal.throwIfAborted();
  recheckMembershipAndConsent(request.space, consent.id, consent.version);
  await respond({
    delegationToken: freshDelegation,
    grantId: consent.id,
    clientAttestation: freshAttestation, // Omit for public OAuth clients.
  });
});
```

Call `respond` once during the `authorize` invocation.
Do not retain it or invoke it from detached work.
Obtain a new delegation for every request, including retries after uncertain delivery.
Never send OAuth sessions, access tokens, refresh tokens, or private keys in the response.

Throw `BackendError` with `SpaceNotManaged`, `NoEligibleGrant`, `InsufficientScope`, or `Unavailable` to refuse a request.
Other backend failures become `InternalServerError` without their private messages.
A delegation has at most 8192 UTF-8 bytes.
A consent ID has at most 256 Unicode code points.
An optional attestation has at most 8192 UTF-8 bytes.
The client enforces these limits and rejects excluded consent IDs.

## Catalogue and hints

`listManagedSpaces(signal)` returns a consistent, immutable list of unique, valid space references.
`null` or `undefined` means an empty list.
The client sorts a copy, computes a SHA-256 revision, and serves bounded pages from one snapshot.
Completion, a new traversal, disconnect, or one minute of idle time releases the snapshot.
Invalid requests do not extend its lifetime.
Authorization must still check current membership independently.

After saving a catalogue change, call:

```ts
await client.notifySpaceAvailable(spaceRef, signal);
```

Success means the daemon accepted a durable hint.
Membership and completed synchronization require separate decisions.
With no active connection, the call throws `ProtocolError` with code `Unavailable`.
Hints and authorization proofs are never replayed after reconnecting.
Periodic catalogue reconciliation recovers missed hints.

The transport uses independent `bigint` request counters in each direction.
It bounds active requests and pending writes, validates envelopes, and rejects reused IDs.
Requests have a 12-second deadline, including their write.
The transport sends control-frame pings every 20 seconds and requires a pong within 10 seconds.
The archive event stream and public authority callbacks remain separate from this SDK.
