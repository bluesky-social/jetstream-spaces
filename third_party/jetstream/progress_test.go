package jetstream

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/endpoint"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/lifecycle"
	"github.com/bluesky-social/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/internal/subscribe"
	"github.com/bluesky-social/jetstream/internal/xrpcapi"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/api/bsky"
	"github.com/jcalabro/atmos/cbor"
	"github.com/stretchr/testify/require"
)

// Keep the actual archive planner, artifact handlers, readable log, and live
// handler in the path. A wrapper is used only to inject an HTTP delivery fault.
func newProgressServer(t *testing.T, sealed [][]segment.Event, active []segment.Event, wrap func(http.Handler) http.Handler) *httptest.Server {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	dir := t.TempDir()
	segDir := t.TempDir()
	now := time.Now().UnixMicro()
	next := uint64(1)
	for i, rows := range sealed {
		writer, err := segment.New(segment.Config{
			Path:              filepath.Join(segDir, ingest.SegmentFilename(uint64(i))),
			MaxEventsPerBlock: 1, FormatVersion: segment.FormatVersion2,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = writer.Close() })
		for _, row := range rows {
			row.Seq = next
			row.WitnessedAt = now
			row.Rev = "3l3qo2vutsw2b"
			next++
			full, err := writer.Append(row)
			require.NoError(t, err)
			if full {
				require.NoError(t, writer.Flush())
			}
		}
		_, err = writer.Seal()
		require.NoError(t, err)
	}
	st, err := store.Open(dir, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	writer, err := ingest.Open(ingest.Config{
		SegmentsDir: segDir, Store: st, Logger: logger,
		FormatVersion: segment.FormatVersion2, ReadLogRetentionBytes: 8 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	for _, row := range active {
		row.WitnessedAt = now
		row.Rev = "3l3qo2vutsw2b"
		require.NoError(t, writer.Append(t.Context(), &row))
	}
	require.NoError(t, lifecycle.WritePhase(st, lifecycle.PhaseSteadyState, time.Now().UTC()))
	m, err := manifest.Open(manifest.Options{SegmentsDir: segDir, Logger: logger})
	require.NoError(t, err)
	require.NoError(t, m.Wait(t.Context()))
	var writerRef atomic.Pointer[ingest.Writer]
	writerRef.Store(writer)
	cold := subscribe.NewColdReader(subscribe.ColdReaderConfig{Manifest: m, WriterRef: &writerRef, BlockCacheBytes: 1 << 20})
	tail, err := subscribe.New(subscribe.Config{Logger: logger}, cold.Read, writer.NextSeq)
	require.NoError(t, err)
	tail.SetReadLogSource(writer.ReadLog)
	live := subscribe.NewHandler(subscribe.Subscription{
		Tail: tail, Store: st, Manifest: m, Writer: writer, Logger: logger,
		Lookback: 36 * time.Hour, V2: true, RequiredProtocolVersion: 2,
	})
	archive := xrpcapi.New(xrpcapi.Config{
		Src: m, Logger: logger, Endpoints: endpoint.Spaces, RequiredProtocolVersion: 2,
		Plan:       xrpcapi.PlanConfig{MaxDIDs: 10000, MaxCollections: 100, MaxEntries: 1},
		Dictionary: xrpcapi.DictionaryConfig{ID: subscribe.DictionaryV2ID, Bytes: subscribe.DictionaryV2()},
	})
	mux := http.NewServeMux()
	mux.Handle("/xrpc/", archive.Handler())
	mux.Handle("/xrpc/network.bsky.jetstream.spaces.subscribeEvents", live)
	var handler http.Handler = mux
	if wrap != nil {
		handler = wrap(handler)
	}
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

func progressClient(t *testing.T, srv *httptest.Server, opts ...Option) *Client {
	t.Helper()
	options := []Option{WithSpaces(), WithProgress(), WithBatchSize(4096), WithDownloadConcurrency(2), WithMaxDownloadAttempts(1)}
	options = append(options, opts...)
	client, err := Subscribe(srv.URL, options...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	engine, ok := client.engine.(*replayEngine)
	require.True(t, ok)
	// Progress must flush pending events itself, not depend on the live timer.
	engine.cfg.MaxBatchDelay = time.Hour
	engine.cfg.LiveBackoffMin = time.Millisecond
	return client
}

func TestProgressEmptyArchiveReportsCaughtUpZero(t *testing.T) {
	t.Parallel()
	srv := newProgressServer(t, nil, nil, nil)
	client := progressClient(t, srv, WithAfterSeq(0))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var caughtUp bool
	for batch, err := range client.Events(ctx) {
		require.NoError(t, err)
		require.Empty(t, batch.Events())
		require.Zero(t, batch.LastCursor())
		through, ok := batch.Progress()
		require.True(t, ok, "zero coverage must retain its presence bit")
		require.Zero(t, through)
		if batch.CaughtUp() {
			require.True(t, client.Stats().LiveConnected, "an empty sealed page alone is not caught up")
			caughtUp = true
			break
		}
	}
	require.True(t, caughtUp, "the empty live scan must certify zero without another record arriving")
}

func TestProgressActiveTailFlushesEventsBeforeCoverage(t *testing.T) {
	t.Parallel()
	for _, filteredFinal := range []bool{false, true} {
		name := "matching final record"
		if filteredFinal {
			name = "filtered final record"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rows := []segment.Event{
				makeCreate(t, 1, "did:plc:author", "app.bsky.feed.post", "one"),
				makeCreate(t, 2, "did:plc:author", "app.bsky.feed.post", "two"),
			}
			if filteredFinal {
				rows = append(rows, makeCreate(t, 3, "did:plc:author", "app.bsky.feed.like", "filtered"))
			}
			srv := newProgressServer(t, nil, rows, nil)
			client := progressClient(t, srv, WithAfterSeq(0), WithCollection("app.bsky.feed.post"))
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var seqs []uint64
			var lastEventCursor uint64
			var caughtUp bool
			for batch, err := range client.Events(ctx) {
				require.NoError(t, err)
				for _, event := range batch.Events() {
					seqs = append(seqs, event.Seq)
				}
				if len(batch.Events()) > 0 {
					lastEventCursor = batch.LastCursor()
				}
				if through, ok := batch.Progress(); ok && through == uint64(len(rows)) {
					require.Equal(t, []uint64{1, 2}, seqs, "coverage cannot overtake a partial live batch")
					require.EqualValues(t, 2, lastEventCursor, "filtered rows must not change event cursors")
					require.Empty(t, batch.Events(), "the control must not become a data event")
					require.Zero(t, batch.LastCursor())
					require.Zero(t, client.Stats().SealedTip, "these records exist only in the active segment")
					caughtUp = batch.CaughtUp()
					break
				}
			}
			require.True(t, caughtUp, "idle active-tip coverage must not wait for another write or the batch timer")
		})
	}
}

func TestProgressActiveBacklogDistinguishesPrefixFromCaughtUp(t *testing.T) {
	t.Parallel()
	const count = subscribe.DefaultReadBatch + 3
	row := makeCreate(t, 1, "did:plc:author", "app.bsky.feed.post", "record")
	rows := make([]segment.Event, count)
	for i := range rows {
		rows[i] = row
	}
	srv := newProgressServer(t, nil, rows, nil)
	client := progressClient(t, srv, WithAfterSeq(0))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var delivered uint64
	var sawPrefix, caughtUp bool
	for batch, err := range client.Events(ctx) {
		require.NoError(t, err)
		for _, event := range batch.Events() {
			delivered++
			require.Equal(t, delivered, event.Seq)
		}
		if through, ok := batch.Progress(); ok {
			require.LessOrEqual(t, through, delivered, "every matching row must be delivered before its certificate")
			if through == subscribe.DefaultReadBatch {
				require.False(t, batch.CaughtUp(), "a successfully scanned prefix is not the pinned live edge")
				sawPrefix = true
			}
			if batch.CaughtUp() {
				require.EqualValues(t, count, through)
				caughtUp = true
				break
			}
		}
	}
	require.True(t, sawPrefix)
	require.True(t, caughtUp)
	require.EqualValues(t, count, delivered)
}

func TestTypedProgressActiveTailAndEmptyZero(t *testing.T) {
	t.Parallel()
	const collection = "app.bsky.feed.like"
	for _, empty := range []bool{false, true} {
		name := "active records"
		if empty {
			name = "empty zero"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var rows []segment.Event
			if !empty {
				rows = append(rows, makeCreateWithPayload(1, "did:plc:author", collection, "like",
					likeCBOR(t, "at://did:plc:subject/app.bsky.feed.post/post", "bafy1")))
				rows = append(rows, makeCreate(t, 2, "did:plc:author", "app.bsky.feed.post", "filtered"))
			}
			srv := newProgressServer(t, nil, rows, nil)
			client := progressClient(t, srv, WithAfterSeq(0), WithCollection(collection), WithRawRecords())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var delivered int
			var caughtUp bool
			for batch, err := range TypedEvents[bsky.FeedLike](ctx, client, collection) {
				require.NoError(t, err)
				for _, event := range batch.Events() {
					require.NoError(t, event.DecodeErr)
					require.NotNil(t, event.Record)
					require.Equal(t, "at://did:plc:subject/app.bsky.feed.post/post", event.Record.Subject.URI)
					require.EqualValues(t, 1, batch.LastCursor())
					delivered++
				}
				if batch.CaughtUp() {
					through, ok := batch.Progress()
					require.True(t, ok)
					require.EqualValues(t, len(rows), through)
					require.Empty(t, batch.Events())
					require.Zero(t, batch.LastCursor())
					caughtUp = true
					break
				}
			}
			require.True(t, caughtUp)
			if empty {
				require.Zero(t, delivered)
			} else {
				require.Equal(t, 1, delivered)
			}
		})
	}
}

func TestProgressSealedPagesDoNotCertifyAfterDownloadFailure(t *testing.T) {
	t.Parallel()
	rows := make([][]segment.Event, 3)
	for i := range rows {
		rows[i] = []segment.Event{makeCreate(t, uint64(i+1), "did:plc:author", "app.bsky.feed.post", "r"+itoaU(uint64(i+1)))}
	}
	var failures atomic.Int64
	srv := newProgressServer(t, rows, nil, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/xrpc/network.bsky.jetstream.spaces.getSegment" && r.URL.Query().Get("name") == ingest.SegmentFilename(1) {
				failures.Add(1)
				http.Error(w, "unavailable archive artifact", http.StatusServiceUnavailable)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	client := progressClient(t, srv, WithAfterSeq(0), WithSnapshotOnly())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var seqs []uint64
	var errorsSeen int
	var prefix bool
	for batch, err := range client.Events(ctx) {
		if err != nil {
			errorsSeen++
			continue // An ignored error must never turn a later page into coverage.
		}
		for _, event := range batch.Events() {
			seqs = append(seqs, event.Seq)
		}
		if through, ok := batch.Progress(); ok {
			require.Less(t, through, uint64(2), "a later successful page cannot bridge the failed artifact")
			require.False(t, batch.CaughtUp(), "sealed-page coverage is never a live-edge certificate")
			prefix = through == 1
		}
	}
	require.NoError(t, ctx.Err())
	require.True(t, prefix)
	require.Positive(t, errorsSeen)
	require.EqualValues(t, 1, failures.Load())
	require.Equal(t, []uint64{1, 3}, seqs, "continuing ordinary event iteration must not restore coverage")
}

func TestProgressSealedDecoderFailurePoisonsLaterPages(t *testing.T) {
	t.Parallel()
	good := makeCreate(t, 1, "did:plc:author", "app.bsky.feed.post", "good")
	bad := good
	bad.Payload = []byte{0xff}
	srv := newProgressServer(t, [][]segment.Event{{good}, {bad, good}, {good}}, nil, nil)
	client := progressClient(t, srv, WithAfterSeq(0), WithSnapshotOnly())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var seqs []uint64
	var errorsSeen int
	var prefix bool
	for batch, err := range client.Events(ctx) {
		if err != nil {
			errorsSeen++
			continue
		}
		for _, event := range batch.Events() {
			seqs = append(seqs, event.Seq)
		}
		if through, ok := batch.Progress(); ok {
			require.Less(t, through, uint64(2), "a malformed selected row cannot be hidden by valid suffix rows")
			require.False(t, batch.CaughtUp())
			prefix = through == 1
		}
	}
	require.NoError(t, ctx.Err())
	require.True(t, prefix)
	require.Positive(t, errorsSeen)
	require.Equal(t, []uint64{1, 3, 4}, seqs)
}

func TestTypedProgressDecoderFailurePoisonsLaterPages(t *testing.T) {
	t.Parallel()
	const collection = "app.bsky.feed.like"
	good := makeCreateWithPayload(1, "did:plc:author", collection, "good",
		likeCBOR(t, "at://did:plc:subject/app.bsky.feed.post/post", "bafy1"))
	bad := good
	var err error
	bad.Payload, err = cbor.Marshal(map[string]any{"$type": collection, "createdAt": int64(123)})
	require.NoError(t, err)
	srv := newProgressServer(t, [][]segment.Event{{good}, {bad, good}, {good}}, nil, nil)
	client := progressClient(t, srv, WithAfterSeq(0), WithSnapshotOnly(), WithCollection(collection), WithRawRecords())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var seqs []uint64
	var decodeErrors int
	var prefix bool
	for batch, err := range TypedEvents[bsky.FeedLike](ctx, client, collection) {
		require.NoError(t, err)
		for _, event := range batch.Events() {
			seqs = append(seqs, event.Event.Seq)
			if event.DecodeErr != nil {
				require.EqualValues(t, 2, event.Event.Seq)
				require.Nil(t, event.Record)
				decodeErrors++
			} else {
				require.NotNil(t, event.Record)
			}
		}
		if through, ok := batch.Progress(); ok {
			require.Less(t, through, uint64(2), "continuing after TypedEvent.DecodeErr must not certify the failed row")
			require.False(t, batch.CaughtUp())
			prefix = through == 1
		}
	}
	require.NoError(t, ctx.Err())
	require.True(t, prefix)
	require.Equal(t, 1, decodeErrors)
	require.Equal(t, []uint64{1, 2, 3, 4}, seqs)
}

func TestProgressLiveEncodingFailureCannotCertifyFailedRow(t *testing.T) {
	t.Parallel()
	good := makeCreate(t, 1, "did:plc:author", "app.bsky.feed.post", "good")
	bad := good
	bad.Payload = []byte{0xff}
	srv := newProgressServer(t, nil, []segment.Event{good, bad, good}, nil)
	client := progressClient(t, srv, WithAfterSeq(0))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var errorsSeen int
	var sawPrefix bool
	for batch, err := range client.Events(ctx) {
		if err != nil {
			errorsSeen++
			if errorsSeen == 2 {
				break
			}
			continue // Exercise reconnect/iteration after the first data failure.
		}
		for _, event := range batch.Events() {
			require.EqualValues(t, 1, event.Seq)
			sawPrefix = true
		}
		if through, ok := batch.Progress(); ok {
			require.Less(t, through, uint64(2))
			require.False(t, batch.CaughtUp())
		}
	}
	require.NoError(t, ctx.Err(), "the failure must surface without waiting for another archive write")
	require.True(t, sawPrefix)
	require.Equal(t, 2, errorsSeen)
}

func TestProgressRequiresExplicitServerAcknowledgement(t *testing.T) {
	t.Parallel()
	var requested atomic.Bool
	srv := newProgressServer(t, nil, nil, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/xrpc/network.bsky.jetstream.spaces.subscribeEvents" {
				requested.Store(r.URL.Query().Get("progress") == "true")
				// Model a server that ignores an unknown progress parameter: the
				// real handler still upgrades, but does not acknowledge progress.
				r = r.Clone(r.Context())
				query := r.URL.Query()
				query.Del("progress")
				r.URL.RawQuery = query.Encode()
			}
			next.ServeHTTP(w, r)
		})
	})
	client := progressClient(t, srv)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var errorsSeen int
	for batch, err := range client.Events(ctx) {
		require.Nil(t, batch)
		require.ErrorIs(t, err, ErrFatal)
		errorsSeen++
	}
	require.NoError(t, ctx.Err())
	require.True(t, requested.Load())
	require.Equal(t, 1, errorsSeen)
}

func TestProgressSealedPrefixPrecedesActiveCaughtUp(t *testing.T) {
	t.Parallel()
	good := makeCreate(t, 1, "did:plc:author", "app.bsky.feed.post", "good")
	filtered := makeCreate(t, 3, "did:plc:author", "app.bsky.feed.like", "filtered")
	srv := newProgressServer(t, [][]segment.Event{{good}}, []segment.Event{good, filtered}, nil)
	client := progressClient(t, srv, WithAfterSeq(0), WithCollection("app.bsky.feed.post"))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var seqs []uint64
	var sealedPrefix, caughtUp bool
	for batch, err := range client.Events(ctx) {
		require.NoError(t, err)
		for _, event := range batch.Events() {
			seqs = append(seqs, event.Seq)
		}
		if through, ok := batch.Progress(); ok {
			switch through {
			case 1:
				require.Equal(t, []uint64{1}, seqs)
				require.False(t, batch.CaughtUp(), "downloaded sealed history does not cover the active backlog")
				sealedPrefix = true
			case 3:
				require.Equal(t, []uint64{1, 2}, seqs)
				require.True(t, batch.CaughtUp())
				caughtUp = true
			}
		}
		if caughtUp {
			break
		}
	}
	require.True(t, sealedPrefix)
	require.True(t, caughtUp)
}
