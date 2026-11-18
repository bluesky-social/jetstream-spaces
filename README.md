# jetstream-spaces

[![Go Reference](https://pkg.go.dev/badge/github.com/bluesky-social/jetstream-spaces.svg)](https://pkg.go.dev/github.com/bluesky-social/jetstream-spaces)
[![Go Version](https://img.shields.io/github/go-mod/go-version/bluesky-social/jetstream-spaces)](https://github.com/bluesky-social/jetstream-spaces/blob/main/go.mod)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue)](https://github.com/bluesky-social/jetstream-spaces/blob/main/jetstream/LICENSE)
[![CI](https://github.com/bluesky-social/jetstream-spaces/actions/workflows/ci.yml/badge.svg)](https://github.com/bluesky-social/jetstream-spaces/actions/workflows/ci.yml)

Archive, replay, and streaming service for AT Protocol Spaces.

Docker images are available [here](https://github.com/bluesky-social/jetstream-spaces/pkgs/container/jetstream-spaces).

## User Documentation

See [how jetstream-spaces fits into your app](docs/HOW_JETSTREAM_SPACES_FITS.md) for an overview and end-to-end flows.

See the [app development guide](docs/JETSTREAM_SPACES_APP_GUIDE.md) for usage and integration documentation.

See the [app WebSocket protocol](docs/APP_WEBSOCKET_PROTOCOL.md) for the `/app` control connection specification.

See [security and network boundaries](docs/SECURITY_BOUNDARY.md) for listener isolation and reverse-proxy routing.

## Examples

See [demo/trailfeed](demo/trailfeed/README.md) for an example Spaces app and [Docker Compose setup](demo/trailfeed/compose.yaml).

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

`./bin/jetstream-spaces --help` lists all flags and `JETSTREAM_SPACES_*` environment variables. Pass `--debug-addr 127.0.0.1:6060` to serve Prometheus metrics on `/metrics` (see [contrib/grafana](contrib/grafana/README.md)).

Use `JETSTREAM_SPACES_ADDR`, `JETSTREAM_SPACES_DEBUG_ADDR`, and `JETSTREAM_SPACES_PLC_URL` to set `--addr`, `--debug-addr`, and `--plc-url` through the environment.
The former names `--listen`, `--debug-listen`, and `JETSTREAM_SPACES_DEBUG_LISTEN` remain supported for compatibility.
If both debug address environment variables are set, `JETSTREAM_SPACES_DEBUG_ADDR` takes precedence.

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
