# Jetstream 🛩️

[![Go Reference](https://pkg.go.dev/badge/github.com/bluesky-social/jetstream.svg)](https://pkg.go.dev/github.com/bluesky-social/jetstream)
[![Go Version](https://img.shields.io/github/go-mod/go-version/bluesky-social/jetstream)](https://github.com/bluesky-social/jetstream/blob/main/go.mod)
[![Latest Release](https://img.shields.io/github/v/release/bluesky-social/jetstream)](https://github.com/bluesky-social/jetstream/releases/latest)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue)](https://github.com/bluesky-social/jetstream/blob/main/LICENSE-DUAL)
[![CI](https://github.com/bluesky-social/jetstream/actions/workflows/ci.yml/badge.svg)](https://github.com/bluesky-social/jetstream/actions/workflows/ci.yml)

Full-network archive, replay, and streaming service for atproto.

Docker images are available [here](https://github.com/bluesky-social/jetstream/pkgs/container/jetstream).

The original jetstream codebase is available [here](https://github.com/bluesky-social/jetstream-legacy).

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

## Indigo source subtree

This checkout vendors upstream Jetstream revision `58c4d7f7a9130e53b40348ad3d1f7aafed0e4843` as a Git source subtree, retaining upstream licenses and module path `github.com/bluesky-social/jetstream`. Indigo resolves it through `replace github.com/bluesky-social/jetstream => ./third_party/jetstream`; upstream remains a separate checkout.

The local patch set extends the shared schemas, standard client, and segment codec with space identity and scoped lifecycle events. Public `network.bsky.jetstream.*` behavior stays unchanged. Spaces uses separate `network.bsky.jetstream.spaces.*` routes with fixed logical `protocolVersion=2` and no `getCapabilities` endpoint. Configure Go consumers with `jetstream.WithSpaces()` or TypeScript consumers with `mode: "spaces"`. Spaces clients retain format 1/2 validation, dictionary compression, framing, and ordered progress without public or legacy fallback. Event `$type` identifiers stay `network.bsky.jetstream.subscribeEvents#...`.

`archive` exposes the existing process runtime/orchestrator and synced producer boundary for Indigo's authenticated Spaces source. Spaces writes format 2, while format 1 public archives remain readable. Unsupported space filters, old contracts, and unknown fields fail explicitly. Shared code and payloads do not merge storage or trust boundaries. No aggregate API-key layer, per-space endpoint, or separate client wrapper is added.

`Subscribe` constructs one private provider and passes it to the shared replay engine. The default provider uses the fixed public contract without capability discovery. `WithSpaces()` selects the Spaces provider factory only during construction. It does not leave a mode for download workers or live consumers to inspect. The Spaces provider still sends the required `protocolVersion=2` field. Both providers share decoding, parallel downloads, batching, cursor handling, and recovery.

Public error checks remain unchanged. `errors.Is` matches `ErrFatal` and `ErrLiveCursorTooOld`. `errors.As` finds `*CursorTooOldError`, underlying `*xrpc.Error` values, and network errors. A malformed live message reports its original cause and stops later coverage certification, but the same connection stays open. Unknown frames also stop later coverage. Typed record decode errors stay separate from stream errors.

See Indigo's `HACKING.md` and `SPACE_JETSTREAM_PLAN.md` for deployment, identity, durability and purge contracts. Generated Jetstream bindings remain owned by this module's canonical `just lexgen` workflow.

The bundled client also supports opt-in ordered scan coverage with
`WithProgress()`. `Batch.Progress()` / `TypedBatch.Progress()` distinguish absent
coverage from a valid zero and include filtered/empty ranges; `CaughtUp()` marks
coverage through the finite live-edge target pinned at connection start. Commit
preceding events before persisting coverage. Progress-only batches contain no
events and leave `LastCursor()` at zero. Unsupported live servers fail explicitly,
and skipped data/decode failures prevent later coverage in the same iteration.


## User Documentation

See the [jetstream documentation website](https://bsky.network/docs/jetstream/) for end-user facing documentation.

See the original [RFD](https://github.com/bluesky-social/jetstream/blob/main/docs/README.md) for a detailed overview for the project goals and design of the system.

## Examples

See the [examples](https://github.com/bluesky-social/jetstream/tree/main/examples) directory of this repo for several minimal usage examples.

You can run them like so:

```sh
# start the nix environment (see below)
just dev

# run any of the examples by name
just run-example live-tail
```

## Developing Locally

Jetstream development uses Nix for a pinned Go and toolchain environment. Install Nix, then enter the dev shell with either:

```sh
./dev.sh
# or
just dev
```

For development purposes, to run against the real production network in a setup that doesn't require a whole-network backfill:

```sh
# backfill 20 random repos, then cut over to the live tail
just run-prod serve --max-backfill-repos=20

# backfill a small number of chosen DIDs (csv), then cut over to the live tail
just run-prod serve --backfill-repos=did:plc:4uz2445cjiw7w4nobfgnu35f
```

This repo also ships with an extremely minimal atproto simulator (PLC, PDS, and the Relay). To run the local environment against it, use two terminals like:

```sh
# terminal 1: starts the simulator on :7777 with 10,000 mock accounts
# (this takes a minute to start up)
just simulator serve

# terminal 2: jetstream points at the simulator
just run serve
```

Simulator and prod data are always isolated, so you can swap between them without worry (they each get a unique data directory).

To fully reset your local environment (warning: destructive action!):

```sh
just clean  # removes all built binaries and all data directories
```

To run the linter and tests, you can do things like:

```sh
just       # run the linter and all -short tests
just lint  # run the linter

just test                     # everything, -short mode
just test ./internal/foo/...  # one package
just test-race                # full suite with -race
just test-long                # full suite without -short

just oracle                   # heavier simulator oracle (stress mode)
```

## Security disclosures

If you discover any security issues, please send an email to security@bsky.app. The email is automatically CCed to the entire team, and we'll respond promptly. See [SECURITY.md](https://github.com/bluesky-social/jetstream/blob/main/SECURITY.md) for more info.

## License

This project is dual-licensed under MIT and Apache 2.0 terms:

- MIT license ([LICENSE-MIT.txt](https://github.com/bluesky-social/jetstream/blob/main/LICENSE-MIT.txt) or http://opensource.org/licenses/MIT)
- Apache License, Version 2.0, ([LICENSE-APACHE.txt](https://github.com/bluesky-social/jetstream/blob/main/LICENSE-APACHE.txt) or http://www.apache.org/licenses/LICENSE-2.0)

Downstream projects and end users may chose either license individually, or both together, at their discretion. The motivation for this dual-licensing is the additional software patent assurance provided by Apache 2.0.

Bluesky Social PBC has committed to a software patent non-aggression pledge. For details see [the original announcement](https://bsky.social/about/blog/10-01-2025-patent-pledge).
