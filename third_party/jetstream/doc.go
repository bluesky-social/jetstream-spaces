// Package jetstream is the official Go client for public Jetstream and Spaces
// archives and live event streams.
//
// A single Client can follow the live firehose, replay full or filtered
// history, or return a point-in-time archive snapshot. A replay reads the
// sealed archive and then cuts over to the live tail without a gap. Events are
// delivered as decoded, JSON-shaped Go values through a range-over-func
// iterator:
//
//	client, err := jetstream.Subscribe("jetstream.us-west.bsky.network",
//		jetstream.WithCollections([]string{"app.bsky.feed.post"}),
//		jetstream.WithAfterSeq(0), // replay from the start of the archive
//	)
//	if err != nil {
//		// handle err
//	}
//	defer client.Close()
//
//	for batch, err := range client.Events(ctx) {
//		if err != nil {
//			continue // handle error; iteration continues unless ctx is done
//		}
//		if err := db.WriteBatch(batch.Events()); err != nil {
//			continue // handle error
//		}
//		if err := db.SaveCursor(batch.LastCursor()); err != nil {
//			continue // handle error
//		}
//	}
//
// A bare Subscribe(host) starts a pure live tail from the current tip.
// Supplying WithAfterSeq starts a replay: the client pages planSnapshot over
// the sealed archive, downloads matching data with getSegment or getBlock, and
// then connects the selected subscribeEvents endpoint at the cutover cursor to
// consume the active segment and follow the live tail. Use
// WithSnapshotOnly to stop after the sealed range; WithBeforeSeq can bound that
// snapshot. There is no client-side cutover buffer or record suppression.
// Archives that require bearer authentication can use
// WithAPIKey with the raw key; it authenticates planSnapshot,
// getSegment, and getBlock only. The public dictionary request and live
// WebSocket remain unauthenticated. The live tail uses the server's
// dictionary-zstd compression by default; use WithZstdCompression(false) to opt
// out. Dictionary fetch or rotation failure degrades to an uncompressed tail
// rather than failing delivery.
// Public subscriptions discover capabilities before data requests. A definitive
// method-not-implemented response permits legacy protocol 1. Other discovery
// failures surface to Events.
// WithSpaces selects network.bsky.jetstream.spaces methods and fixed protocol 2.
// Spaces subscriptions do not discover capabilities or fall back to public
// Jetstream. Archive format checks and compression dictionary lookup still apply.
// All managed spaces are included, with no space selector. Include Event.Space
// in record keys while retaining the original DID, collection, and record key.
//
// WithProgress opts into ordered coverage, separate from matching-event cursors.
// Batch.Progress returns (throughSeq, present), including (0, true) for an empty
// scanned prefix. The client flushes preceding events before progress-only
// batches; commit those events before persisting coverage. LastCursor continues
// to mean the maximum matching-event seq, and is zero on progress-only batches.
// Batch.CaughtUp identifies coverage through the finite live-edge target pinned
// at connection start; sealed-page progress never sets it. Neither connecting
// nor observing Stats is a readiness proof. Coverage is relative to the requested
// filters and replay/resume floor. A skipped block/row/frame or typed DecodeErr
// suppresses further coverage for that Events run, even if iteration continues;
// restart from saved coverage after resolving the failure. TypedBatch exposes
// matching Progress and CaughtUp methods. Unsupported live sources fail the
// progress handshake; callers not opting in keep the ordinary event-only stream.
//
// Delivery is at-least-once and the contract is eventually-consistent: the
// caller must process events idempotently and FOLD the stream (creates/updates
// apply; deletes, account-deletes, syncs, and scope actions remove). Scoped sync
// and repoRemoved target (Space,DID); spaceDeleted targets Space, while a genuine
// public deleted-account marker targets its DID across namespaces. These markers
// survive collection filters unless explicitly excluded by WithKinds, and
// space-wide deletion also bypasses DID matching. If the live cursor ages below
// the server's lookback window during a slow handoff, the client transparently
// replays the missing archive range from its last processed seq rather than
// silently skipping the gap.
//
// Sequence values are monotonic but need not be contiguous: an unclean server
// restart can leave a durable registered vacancy so a seq observed before the
// crash is never reused. The client accepts that ordinary forward jump and
// continues deduplicating by seq.
//
// The client deliberately exposes a minimal public surface: the Client, its
// options, and the decoded Event shape. Transport, planning, download, and
// cutover machinery is unexported within this package.
package jetstream
