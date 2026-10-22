// Package segment implements the jetstream segment file format: a
// columnar, zstd-compressed, length-prefixed binary log of atproto
// firehose events. Every active segment can be sealed into an
// immutable, self-describing file with a footer (block index,
// segment-level DID bloom, per-block DID blooms, collection block
// index) and a finalized 256-byte header carrying an xxh3 checksum
// over the metadata.
//
// The package is split by responsibility: event.go, block.go, and
// zstd.go define the row layout and block wire format; writer.go owns
// the active-segment file state machine (append, flush, fsync, seal);
// header.go, footer.go, bloom.go, and collection.go are pure
// encode/decode for footer sub-formats; seal.go orchestrates the
// seal walk-and-write pass; reader.go ships a goroutine-safe public
// Reader for sealed files.
//
// Format versions are explicit. Config.FormatVersion defaults to v1, whose
// bytes and public namespace remain unchanged. V2 persists the version at
// active-header offset 12 (checksum stays zero until seal), and sealed headers
// retain it. A writer cannot resume a file with a different selected version.
// Both reader versions validate each frame against its file's version.
//
// A decompressed v2 block begins with uint32(0xffffffff), uint16(2), a zero
// uint16 reserved field, uint32 event count and uint32 space dictionary count.
// Each dictionary entry is uint16 byte length followed by its bytes; ID 0 is
// the explicit empty/public namespace. Fixed columns then follow the v1 order,
// with a uint32 space-ID column after Kind and Collection/Rkey lengths widened
// to uint16. The remaining variable columns and payload bytes are unchanged.
// The impossible v1 event-count escape identifies raw frames unambiguously.
// V2 footer collection-table lengths are also uint16, dispatched by header.
// Scope markers use canonical DAG-CBOR helpers and the $scope index sentinel;
// their blocks bypass DID pruning because a spaceDeleted marker has no author.
// Rewrites and patches retain format, payload, block topology and historical
// seq/time envelopes, including explicitly encoded empty blocks.
//
// Writer is not safe for concurrent use; callers serialize access.
// Reader is safe for concurrent reads.
//
// The package contains no goroutines, timers, or context plumbing;
// lifecycle (time-based flushes, when to seal, graceful shutdown,
// metadata coupling) is the responsibility of the ingestion
// orchestrator that composes Writer with the rest of the system.
package segment
