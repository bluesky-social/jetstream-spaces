# jetstream-spaces

[![Go Reference](https://pkg.go.dev/badge/github.com/bluesky-social/jetstream-spaces.svg)](https://pkg.go.dev/github.com/bluesky-social/jetstream-spaces)
[![Go Version](https://img.shields.io/github/go-mod/go-version/bluesky-social/jetstream-spaces)](https://github.com/bluesky-social/jetstream-spaces/blob/main/go.mod)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue)](https://github.com/bluesky-social/jetstream-spaces/blob/main/jetstream/LICENSE)
[![CI](https://github.com/bluesky-social/jetstream-spaces/actions/workflows/ci.yml/badge.svg)](https://github.com/bluesky-social/jetstream-spaces/actions/workflows/ci.yml)

Archive, replay, and streaming service for AT Protocol Spaces.

jetstream-spaces runs next to your app's backend and syncs every Space your app follows. Your app tells it which spaces to follow and lends it read access from signed-in users. jetstream-spaces fetches and verifies records from each member's PDS, keeps them in a private archive, and serves them back to your app as one Jetstream-shaped stream with replay and live updates.

New to space sync? Start with the [Space Sync guide](https://atproto.com/guides/space-sync) and the [Build a Shared Space App tutorial](https://atproto.com/guides/shared-space-tutorial) on atproto.com.

Docker images are available [here](https://github.com/bluesky-social/jetstream-spaces/pkgs/container/jetstream-spaces).

## Client SDKs

Your app talks to jetstream-spaces over two private connections: a control connection that supplies the list of spaces and read authorization, and an event stream that delivers records.

| Task | TypeScript | Go |
| --- | --- | --- |
| App control | `SpaceSyncController` from [`@bsky/space-sync`](https://npmx.dev/package/@bsky/space-sync) | [`appclient`](appclient) |
| Archive replay and live events | `SpaceSyncStream` and `SpaceSyncIndexer` from [`@bsky/space-sync`](https://npmx.dev/package/@bsky/space-sync) | [`jetstream`](jetstream) with `jetstream.WithSpaces()` |

jetstream-spaces only reads. In TypeScript, create spaces, manage members, and write records with [`@atproto/lex-space`](https://github.com/bluesky-social/atproto/tree/main/packages/lex/lex-space). The [app WebSocket protocol](docs/APP_WEBSOCKET_PROTOCOL.md) specifies the control connection for clients in other languages.

## User Documentation

- [How jetstream-spaces fits into your app](docs/HOW_JETSTREAM_SPACES_FITS.md): an overview and end-to-end flows, using the trailfeed demo.
- [App development guide](docs/JETSTREAM_SPACES_APP_GUIDE.md): the full integration reference, including authorization, recovery, and failure paths.
- [App WebSocket protocol](docs/APP_WEBSOCKET_PROTOCOL.md): the `/app` control connection specification, for SDK implementers.
- [Security and network boundaries](docs/SECURITY_BOUNDARY.md): listener isolation and reverse-proxy routing.

## Examples

- [Build a Shared Space App](https://atproto.com/guides/shared-space-tutorial): a TypeScript shared calendar, built step by step.
- [demo/trailfeed](demo/trailfeed/README.md): a Go activity-sharing app, with a [Docker Compose setup](demo/trailfeed/compose.yaml).

## Compiling

Requires Go 1.27.3+ (or Nix for the pinned toolchain):

```sh
go build -o bin/jetstream-spaces ./cmd/jetstream-spaces
```

## Run

Generate a shared broker secret for the app control connection:

```sh
(umask 077; openssl rand -hex 32 > broker-token)
```

Start the daemon:

```sh
./bin/jetstream-spaces \
  --public-origin https://sync.example.com \
  --notification-listen :3004 \
  --addr 127.0.0.1:3002 \
  --broker-token-file ./broker-token \
  --public-jetstream-url https://jetstream.us-east.bsky.network/ \
  --data-dir ./data/jetstream-spaces
```

jetstream-spaces listens in two places:

- `--addr` is private: only your app's backend should reach it. It serves the `/app` control connection and the event stream for every space you sync.
- `--notification-listen` receives callbacks from space authorities. Put it behind an HTTPS reverse proxy at the address you set with `--public-origin`. See [security and network boundaries](docs/SECURITY_BOUNDARY.md#public-notification-listener-and-reverse-proxy) for the two routes to forward.

## Configuration

Every flag can also be set with the environment variable shown. `./bin/jetstream-spaces --help` prints the full list.

### Required

| Flag | Environment variable | Description |
| --- | --- | --- |
| `--public-origin` | `JETSTREAM_SPACES_PUBLIC_ORIGIN` | Public HTTPS origin (port 443) that space authorities send notifications to. Keep it stable across restarts. |
| `--public-jetstream-url` | `JETSTREAM_SPACES_PUBLIC_JETSTREAM_URL` | Public Jetstream root, used only for account events such as deactivations and deletions. |
| `--broker-token-file` | `JETSTREAM_SPACES_BROKER_TOKEN_FILE` | File containing the shared secret your app uses to authenticate the control connection. |

### Listeners and storage

| Flag | Environment variable | Default | Description |
| --- | --- | --- | --- |
| `--addr` | `JETSTREAM_SPACES_ADDR` | `127.0.0.1:3002` | Private listener for app control, the event stream, archive downloads, and status. |
| `--notification-listen` | `JETSTREAM_SPACES_NOTIFICATION_LISTEN` | `:3004` | Public listener for authority callbacks. |
| `--data-dir` | `JETSTREAM_SPACES_DATA_DIR` | `./data/jetstream-spaces` | Archive and sync state. Keep it durable and back it up; it also holds the secret behind per-space notification tokens. |
| `--debug-addr` | `JETSTREAM_SPACES_DEBUG_ADDR` | disabled | Private Prometheus `/metrics` listener (see [contrib/grafana](contrib/grafana/README.md)). |
| `--log-level` | `JETSTREAM_SPACES_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error`. Logs are JSON on stderr. |

`--listen`, `--debug-listen`, and `JETSTREAM_SPACES_DEBUG_LISTEN` are older names for `--addr` and `--debug-addr`, and still work. If both debug address variables are set, `JETSTREAM_SPACES_DEBUG_ADDR` wins.

### Sync behavior

| Flag | Environment variable | Default | Description |
| --- | --- | --- | --- |
| `--relay-only` | `JETSTREAM_SPACES_RELAY_ONLY` | `false` | Skip importing existing records; only relay writes that arrive after registration. Leave it off if your app needs a space's existing records. |
| `--reconcile-interval` | | `1m` | How often to re-read your app's space list and each space's writers. |
| `--full-inventory-interval` | | `24h` | How often to list every writer in full, to catch removed writers. |
| `--plc-url` | `JETSTREAM_SPACES_PLC_URL` | `https://plc.directory` | PLC directory used to resolve DIDs. |

### Limits

| Flag | Default | Description |
| --- | --- | --- |
| `--max-concurrent-spaces` | `256` | Spaces being synced at once. |
| `--max-concurrent-per-host` | `16` | Concurrent requests to any one PDS or authority. |
| `--max-acquisitions-per-second` | `100` | Read-credential requests per second, including at startup. |
| `--did-cache-size` | `250000` | Cached DID and handle entries. |

### Development only

`--allow-loopback-upstreams` permits plain-HTTP loopback PDSes, authorities, and public Jetstream fixtures, plus an `http://localhost:<port>` public origin. Don't use it in production.

## Running with Docker

Build the image locally, or pull `ghcr.io/bluesky-social/jetstream-spaces:<tag-or-sha>`:

```sh
docker build -t jetstream-spaces:local .
```

Run the container (the image defaults `JETSTREAM_SPACES_DATA_DIR` to `/data`):

```sh
(umask 077; openssl rand -hex 32 > broker-token)
mkdir -p data/jetstream-spaces

docker run -d --name jetstream-spaces --restart unless-stopped \
  -p 127.0.0.1:3002:3002 \
  -p 127.0.0.1:3004:3004 \
  --user "$(id -u):$(id -g)" \
  -v "$PWD/data/jetstream-spaces:/data:Z" \
  -v "$PWD/broker-token:/run/secrets/broker-token:ro,Z" \
  jetstream-spaces:local \
  --public-origin https://sync.example.com \
  --notification-listen :3004 \
  --addr :3002 \
  --broker-token-file /run/secrets/broker-token \
  --public-jetstream-url https://jetstream.us-east.bsky.network/
```

See [demo/trailfeed/compose.yaml](demo/trailfeed/compose.yaml) for a multi-container Docker Compose setup.

## Developing Locally

Development uses Nix for a pinned Go and CI toolchain environment. Enter the dev shell or run `just` recipes directly:

```sh
nix develop --extra-experimental-features 'nix-command flakes'
```

Run builds and checks with `just`:

```sh
just build                    # build bin/jetstream-spaces
just fmt                      # format Go files
just lint                     # run golangci-lint
just lint-workflows           # run actionlint

just test                     # unit tests with -race
just test ./jetstreamspaces/...     # one package
just test-integration         # full suite including storage stress tests
just test-integration -short  # faster integration stress run
just check                    # fmt-check, build, lint, lint-workflows, test-unit
```

## Security disclosures

If you discover any security issues, please send an email to security@bsky.app. The email is automatically CCed to the entire team, and we'll respond promptly. See [SECURITY.md](SECURITY.md) for more info.

## License

This project is dual-licensed under MIT and Apache 2.0 terms:

- MIT license ([jetstream/LICENSE](jetstream/LICENSE) or http://opensource.org/licenses/MIT)
- Apache License, Version 2.0, ([jetstream/LICENSE](jetstream/LICENSE) or http://www.apache.org/licenses/LICENSE-2.0)

Downstream projects and end users may choose either license individually, or both together, at their discretion. The motivation for this dual-licensing is the additional software patent assurance provided by Apache 2.0.

Bluesky Social PBC has committed to a software patent non-aggression pledge. For details see [the original announcement](https://bsky.social/about/blog/10-01-2025-patent-pledge).
