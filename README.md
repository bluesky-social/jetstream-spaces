# space-sync

space-sync is a service for apps that use AT Protocol Spaces. It reads records with permissions supplied by your app and combines updates from those spaces into one Jetstream-shaped stream.

Your app supplies the spaces to follow and the authorization to read them. Start with [how space-sync fits into your app](docs/HOW_SPACE_SYNC_FITS.md) for a trailfeed example with sequence diagrams that explain writes, synchronization, and viewer access. Use the [app development guide](docs/SPACE_SYNC_APP_GUIDE.md) for the full integration rules.

The private event stream uses `/xrpc/network.bsky.jetstream.spaces.subscribeEvents`. Filter it by space type with `spaceTypes=rehab.syndrome.trailfeed`, or use `jetstream.WithSpaceTypes` in the Go client. The selector matches that type across all users and combines with collection filtering. Configure Go archive consumers with `jetstream.WithSpaces()` or TypeScript consumers with `mode: "spaces"`. The `network.bsky.jetstream.spaces` namespace selects the API contract. Clients use these routes directly, without `getCapabilities` discovery or public route fallback. The [endpoint table](docs/SPACE_SYNC_APP_GUIDE.md#7-consume-the-private-archive-into-a-projection) lists the archive, dictionary, and status routes. Public Jetstream account updates keep their existing routes.

Go apps can import [`appclient`](appclient) to connect through their existing OAuth sessions and database. Read the [app WebSocket protocol](docs/APP_WEBSOCKET_PROTOCOL.md) for the exact contract, including TypeScript client requirements. The [Go integration section](docs/SPACE_SYNC_APP_GUIDE.md#go-integration-with-appclient) shows the reconnecting app client.

[`protocol`](protocol) is the public shared Go protocol contract for both ends: payloads, envelopes, errors, method codes, and connection constants. `appclient` adds app-side connection and backend conveniences; the WebSocket contract does not require Go.

The [trailfeed demo](demo/trailfeed/README.md) is a private activity app built with Lit web components. It accepts GPX, TCX, and FIT files, shows activity summaries and routes on OpenStreetMap, lets readers cheer activities, and lets each owner choose readers by handle. Its UI bundle is embedded in the Go app binary. Its [Compose file](demo/trailfeed/compose.yaml) runs the app with space-sync. It requires an existing Spaces-capable PDS.

## Requirements

To run space-sync, you need:

- Go 1.27.3, or Nix for the included development shell.
- An app configured as described in the app development guide.
- Spaces services that support the draft APIs.
- A private file containing the secret shared by the app and daemon.
- A stable public HTTPS endpoint for registration confirmation and space-update callbacks.
- Access to a public Jetstream service for account updates.

## Run

Run the commands below from the repository root. If you use Nix, open the development shell first:

```sh
nix develop --extra-experimental-features 'nix-command flakes'
```

Save the shared secret in a private file. Configure your app's `SyncURL` as `http://127.0.0.1:3002` and use the same secret. The app opens its control WebSocket at `/app` on the same private listener as the archive and event stream. It does not host catalogue or authorization HTTP endpoints.

Replace the secret file and public HTTPS origin below with your deployment values:

```sh
go run ./cmd/space-sync \
  --notification-listen :3004 \
  --public-origin https://sync.boards.example \
  --broker-token-file /path/to/broker-secret \
  --public-jetstream-url https://jetstream.us-east.bsky.network/ \
  --listen 127.0.0.1:3002 \
  --data-dir ./data/space-sync
```

Do not expose port 3002 to the public internet. It serves records from all configured spaces. Keep `./data/space-sync` across restarts to preserve saved records and progress.

Set `--public-origin` or `SPACE_SYNC_PUBLIC_ORIGIN` to the daemon's public HTTPS origin, such as `https://sync.boards.example`. The daemon passes this URL to `com.atproto.space.authorizeSpaceSync` as its notification endpoint.

Route `POST /xrpc/com.atproto.space.confirmRegistration` and `POST /xrpc/com.atproto.space.notifySpaceUpdate` to port 3004 through an HTTPS reverse proxy. Keep these routes reachable without a proxy login challenge. The authority confirms registration with a challenge and includes a separate secret token for each space in callback bodies. The daemon also serves `GET /.well-known/did.json` for compatibility. Notification registration does not require that document.

The app connects directly to the private listener for control and archive events. It does not relay callbacks. Keep the public origin and data directory stable across restarts. The data directory contains the secret used to derive notification tokens.

For the full list of flags, run `go run ./cmd/space-sync --help`.

## Suggested deployment

Run one app backend and one space-sync process on the same host. Give space-sync its own persistent local volume. Keep one active writer for that volume and one active app control connection. The app owns OAuth sessions, its database, and viewer access rules. The daemon owns synchronization state and the private archive.

```mermaid
flowchart LR
    Browser --> Proxy[HTTPS reverse proxy]
    Authority[Space authorities] --> Proxy
    subgraph Host[Application host]
        Proxy -->|App routes| App[App backend]
        Proxy -->|Two callback routes| Notify[space-sync :3004]
        App -->|Control and events on loopback :3002| Sync[space-sync]
        Notify --> Sync
        Sync --> Disk[(Persistent archive volume)]
    end
    Sync -->|Authorized reads| PDS[Users' PDSes and space authorities]
    Sync -->|Account events| Jetstream[Public Jetstream]
```

Bind `--listen` to `127.0.0.1:3002`. Bind `--notification-listen` to `127.0.0.1:3004` when the reverse proxy runs on the same host. Keep `/app`, archive downloads, status, and the optional metrics listener private. Give the app and daemon the same broker-token file. The callback tokens are separate from this broker secret.

A separate callback hostname keeps the proxy rules small. For example, Caddy can expose only the required methods and paths:

```caddyfile
sync.boards.example {
    @callbacks {
        method POST
        path /xrpc/com.atproto.space.confirmRegistration /xrpc/com.atproto.space.notifySpaceUpdate
    }
    handle @callbacks {
        reverse_proxy 127.0.0.1:3004
    }
    handle {
        respond 404
    }
}
```

For containers, put the app and daemon in the same network namespace so that their private connection uses loopback. The [trailfeed Compose example](demo/trailfeed/compose.yaml) uses this layout. Separate hosts can use a literal private IP and network access controls. The Go control client accepts localhost and literal private IPs, and rejects service DNS names. Do not publish port 3002 through a tunnel or public load balancer.

Persist and back up the archive volume and the app's OAuth/database storage separately. Restore the daemon's complete data directory so that checkpoints and notification tokens stay consistent. Allow outbound HTTPS to PDSes, space authorities, identity services, and the public account-event source. Deploy compatible versions of those Spaces services and this daemon. If a gap exceeds 72 hours, the daemon lists the full writer set before resuming.

## Metrics

Pass `--debug-listen 127.0.0.1:6060` (or set `SPACE_SYNC_DEBUG_LISTEN`) to expose Prometheus metrics on `/metrics`. The same endpoint serves the space-sync source metrics (`space_sync_*`) and the shared Jetstream archive metrics (`jetstream_*`). Do not expose the debug listener to the public internet.

Logs are JSON on stderr. `--log-level debug|info|warn|error` (or `SPACE_SYNC_LOG_LEVEL`) controls verbosity; routine per-repo and per-notification detail is logged at `debug`.

The Grafana dashboard is in [`contrib/grafana/spacesync.json`](contrib/grafana/spacesync.json); see [`contrib/grafana/README.md`](contrib/grafana/README.md) for scrape and import instructions.

## Development

The [justfile](justfile) defines the build, test, and lint commands used locally and in CI. Each recipe runs in the pinned Nix CI shell. To get `just` and the tools, enter that shell from the repository root:

```sh
nix develop --extra-experimental-features 'nix-command flakes' .#ci
just --list
```

Compile the daemon, run tests without the integration build tag, or run all standard CI checks:

```sh
just build  # writes bin/space-sync
just test-unit
just check
```

Use `just fmt` to format Go files, `just lint` to lint Go code, and `just lint-workflows` to lint GitHub Actions workflows. Test recipes accept extra Go test flags, such as `just test-unit -short`. The `just test` command is an alias for `just test-unit`.

Run the full storage integration stress tests with:

```sh
just test-integration
```

This command enables the `integration` build tag and runs all race tests with a 20-minute timeout per package. Use `just test-integration -short` for 30 writer stress cases instead of 1,000.

The [integration workflow](.github/workflows/integration.yml) runs after pushes to `main` that change Go files, Go dependencies, test fixtures, or the Go test configuration. It skips pull request runs. The [CI workflow](.github/workflows/ci.yml) runs the standard recipes on pull requests and pushes to `main`.

The Spaces service schemas live in [`lexicons`](lexicons).
Non-Spaces schemas and shared Jetstream definitions stay in [`jetstream/lexicons`](jetstream/lexicons).
Regenerate the status binding from the repository root with the pinned Indigo generator:

```sh
go run github.com/bluesky-social/indigo/cmd/lexgen@v0.0.0-20261116094358-f007423009b2 --modern --build-file cmd/lexgen/spacesync.json lexicons/network/bsky/jetstream/spaces/getStatus.json
```

The archive engine and Go client live in [`jetstream`](jetstream), within this Go module. Its README records the source revision, attribution, and retained scope. The root test command includes these packages.

Regenerate the Jetstream bindings with `go generate ./jetstream` from the repository root.

The Indigo dependency in `go.mod` is pinned to commit `f007423009b2` from the [`identity-cache-sizing` branch](https://github.com/bluesky-social/indigo/tree/identity-cache-sizing).

This version follows [Spaces proposal revision `2755e73`](https://github.com/bluesky-social/proposals/blob/2755e73a31511c54729921b50340944ba8b02c93/0016-permissioned-data/README.md). It uses STAR snapshots, HPKE export-only P-256 secrets, and HTTP Message Signatures for response authentication. Each operation-log page carries an authenticated commit. The PDS and space authority must support this draft. Indigo [#1521](https://github.com/bluesky-social/indigo/pull/1521) depends on [#1445](https://github.com/bluesky-social/indigo/pull/1445) and [#1555](https://github.com/bluesky-social/indigo/pull/1555). [#1527](https://github.com/bluesky-social/indigo/pull/1527) adds cache sizing above #1521.

The daemon uses its own [bounded identity cache](identitycache). Clearing a cached identity also stops older lookups from restoring it. The `--did-cache-size` flag limits each of the DID and handle caches.

An identity refresh can also discard pending handle lookups whose account is not yet known. This favors safe identity checks over avoiding a repeated lookup.

Identity lookups use the configured DNS resolver and HTTPS. They do not dial nameservers advertised by a handle's domain.

The [`localnet`](localnet) package holds the shared private-network policy for app integration traffic.
