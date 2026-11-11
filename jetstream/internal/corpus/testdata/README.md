# Segment corpus fixtures

These fixtures come from Bluesky Jetstream revision
`58c4d7f7a9130e53b40348ad3d1f7aafed0e4843`.
They retain the original bytes captured or generated for its corpus tests.
The test runs offline.

`repo.car` is a production repository snapshot for the maintainer-owned account
`did:plc:53iucmf5ldftgqyf2ac7hmhd`.
The upstream project captured it on 2026-07-04 with `goat repo export` from
`github.com/bluesky-social/indigo`, revision
`v0.0.0-20260629160527-dfe5578fd537`.

`golden_corpus_segment.jss` is the sealed segment produced by a known-good
Jetstream build from those records, with fixed sequence numbers and timestamps.
The corpus test compares newly written bytes with this committed file.
It also opens the committed file and compares every decoded event with the
fixture records.
These two comparisons detect matching writer and reader bugs that a round-trip
test alone can miss.

Run the test from the repository root:

```sh
go test ./jetstream/internal/corpus
```

For an intentional format change, regenerate the golden file with:

```sh
go test ./jetstream/internal/corpus -run TestCorpusSegmentGolden -update
```

Explain every golden-file change in the review.
The on-disk format is documented in `jetstream/segment/doc.go`.
