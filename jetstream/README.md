# Jetstream code in jetstream-spaces

This directory contains code derived from [Bluesky Jetstream](https://github.com/bluesky-social/jetstream), adapted for jetstream-spaces.
The original source revision is `58c4d7f7a9130e53b40348ad3d1f7aafed0e4843`.
The extraction also retains the Spaces changes previously maintained in this repository under `third_party/jetstream`.
Copyright and the original MIT/Apache-2.0 license terms are in [LICENSE](LICENSE).
Historical design references in retained comments refer to documents in that upstream revision.

This code belongs to the jetstream-spaces Go module.
Import it through `github.com/bluesky-social/jetstream-spaces/jetstream` and its subpackages.
Changes and tests are maintained here. Updates from upstream require review and selective porting.

## Retained scope

The root package provides the Go client and event types.
It supports Spaces archive replay and live streams, plus public Jetstream consumption for account updates and the CLI.
The `archive` package accepts verified events and source metadata from jetstream-spaces.
It owns durable storage, sequencing, recovery, deletion, author visibility, and serving.

The `segment` package defines the archive file format.
The internal packages provide the writer, metadata store, compaction, snapshot planning, HTTP downloads, live subscriptions, and metrics.
Tests retain the codec fixtures, durability checks, and source lifecycle coverage used by this implementation.

The full-network backfill and firehose producers are excluded.
The timestamp-import service, status web UI, upstream commands, deployment files, and full-network simulator are also excluded.
Spaces still exposes its machine-readable status endpoint and Prometheus metrics.

## Compatibility and maintenance

The package move does not change the stored segment formats or the Spaces wire contract.
Spaces uses `network.bsky.jetstream.spaces.*`. The namespace selects the API contract.
Event `$type` identifiers retain the `network.bsky.jetstream.subscribeEvents#...` namespace.
The client retains format 1 and format 2 readers and dictionary compression.
See [segment/doc.go](segment/doc.go) and the [app guide](../docs/JETSTREAM_SPACES_APP_GUIDE.md) for the contracts.

Source metadata must become durable only after the corresponding segment data is durable.
Recovery must preserve sequence reservations, deletion fences, and author visibility.
Changes to those rules require the existing archive and jetstream-spaces acceptance tests to pass.

Run all tests from the repository root:

```sh
go test -race ./...
```

The Spaces service schemas live in the root [`lexicons`](../lexicons) directory.
Non-Spaces schemas and shared event definitions live in this directory's [`lexicons`](lexicons).
Regenerate the retained API bindings from the repository root:

```sh
go generate ./jetstream
```
