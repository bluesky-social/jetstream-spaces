# space-sync

space-sync is a service for apps that use AT Protocol Spaces. It reads records with permissions supplied by your app and combines updates from those spaces into one Jetstream-compatible stream.

Your app supplies the spaces to follow and the authorization to read them. See the [app development guide](SPACE_SYNC_APP_GUIDE.md) for the integration details.

Go apps can import [`appserver`](appserver) to serve the app-side protocol through their existing OAuth sessions and database. The [Go integration section](SPACE_SYNC_APP_GUIDE.md#go-integration-with-appserver) explains the adapters and public and private routes.

The [private feed demo](demo/privatefeed/README.md) provides text posts with author-approved readers. The existing Compose setup runs this app.

The [scratchpad demo](demo/scratchpad/README.md) provides one private blob-backed note per account, with plain HTML forms and no sharing controls. Its SQLite record view comes only from space-sync. Both demos require an existing Spaces-capable PDS.

## Requirements

To run space-sync, you need:

- Go 1.27.2, or Nix for the included development shell.
- An app configured as described in the app development guide.
- Spaces services that support the draft APIs.
- A private file containing the shared secret that your app accepts.
- Access to a public Jetstream service for account updates.

## Run

Run the commands below from the repository root. If you use Nix, open the development shell first:

```sh
nix develop --extra-experimental-features 'nix-command flakes'
```

Start your configured app. Save its shared secret in a private file. Replace `/path/to/broker-secret` below with that file path.

This example uses an app at `http://127.0.0.1:3000`:

```sh
go run ./cmd/space-sync \
  --app-url http://127.0.0.1:3000 \
  --broker-token-file /path/to/broker-secret \
  --public-jetstream-url https://jetstream.us-east.bsky.network/ \
  --listen 127.0.0.1:3002 \
  --data-dir ./data/space-sync
```

Do not expose port 3002 to the public internet. It serves records from all configured spaces. Keep `./data/space-sync` across restarts to preserve saved records and progress.

For the full list of flags, run `go run ./cmd/space-sync --help`.

## Metrics

Pass `--debug-listen 127.0.0.1:6060` (or set `SPACE_SYNC_DEBUG_LISTEN`) to expose Prometheus metrics on `/metrics`. The same endpoint serves the space-sync source metrics (`space_sync_*`) and the shared Jetstream archive metrics (`jetstream_*`). Do not expose the debug listener to the public internet.

Logs are JSON on stderr. `--log-level debug|info|warn|error` (or `SPACE_SYNC_LOG_LEVEL`) controls verbosity; routine per-repo and per-notification detail is logged at `debug`.

The Grafana dashboard is in [`contrib/grafana/spacesync.json`](contrib/grafana/spacesync.json); see [`contrib/grafana/README.md`](contrib/grafana/README.md) for scrape and import instructions.

## Development

The Nix shell includes the development tools. Run the tests from the repository root:

```sh
go test -race ./...
```

The [workflow](.github/workflows/ci.yml) lists the full checks. In the Nix shell, also run `golangci-lint run --timeout 5m ./...` and `actionlint` before pushing.

The Indigo dependency in `go.mod` is pinned to commit `803adb37d550` from the [`identity-cache-sizing` branch](https://github.com/bluesky-social/indigo/tree/identity-cache-sizing).

A MAC checks response data with a shared secret. This version uses STAR repo snapshots, response MACs, and dedicated writer `#atproto_kem` keys. The PDS and space authority must support the same Spaces draft.

The daemon uses its own [bounded identity cache](identitycache). Clearing a cached identity also stops older lookups from restoring it. The `--did-cache-size` flag limits each of the DID and handle caches.

An identity refresh can also discard pending handle lookups whose account is not yet known. This favors safe identity checks over avoiding a repeated lookup.

Identity lookups use the configured DNS resolver and HTTPS. They do not dial nameservers advertised by a handle's domain.

The [`localnet`](localnet) package holds the shared private-network policy for app integration traffic.
