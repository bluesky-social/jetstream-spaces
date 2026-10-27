package subscribe_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/internal/subscribe"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
)

func coldProgressServer(t *testing.T, st *store.Store, w *ingest.Writer, m *manifest.Manifest, batchSize int) *httptest.Server {
	t.Helper()
	makeSteadyState(t, st)
	var writerRef atomic.Pointer[ingest.Writer]
	writerRef.Store(w)
	cold := subscribe.NewColdReader(subscribe.ColdReaderConfig{
		Manifest: m, WriterRef: &writerRef, BlockCacheBytes: 1 << 20,
	})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	tail, err := subscribe.New(subscribe.Config{Logger: logger, ReadBatch: batchSize}, cold.Read, w.NextSeq)
	require.NoError(t, err)
	tail.SetReadLogSource(w.ReadLog)
	srv := httptest.NewServer(subscribe.NewHandler(subscribe.Subscription{
		Tail: tail, Store: st, Manifest: m, Writer: w, Logger: logger,
		V2: true, Lookback: 36 * time.Hour,
	}))
	t.Cleanup(srv.Close)
	return srv
}

func readColdProgress(t *testing.T, conn *websocket.Conn, through uint64, caughtUp bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, body, err := conn.Read(ctx)
	require.NoError(t, err)
	var frame struct {
		Type    string `json:"$type"`
		Payload struct {
			Type       string `json:"$type"`
			ThroughSeq *int64 `json:"throughSeq"`
			CaughtUp   *bool  `json:"caughtUp"`
		} `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(body, &frame))
	require.Equal(t, "message", frame.Type)
	require.Equal(t, "network.bsky.jetstream.subscribeEvents#progress", frame.Payload.Type)
	require.NotNil(t, frame.Payload.ThroughSeq)
	require.NotNil(t, frame.Payload.CaughtUp)
	require.Equal(t, int64(through), *frame.Payload.ThroughSeq)
	require.Equal(t, caughtUp, *frame.Payload.CaughtUp)
}

func TestHandlerV2_ProgressColdActiveSealedAndCompacted(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"active", "sealed", "compacted"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			var st *store.Store
			var w *ingest.Writer
			if mode == "active" {
				st, w, _, _ = openActiveColdReader(t, 2, 2)
			} else {
				dir := t.TempDir()
				path := filepath.Join(dir, "segments", ingest.SegmentFilename(0))
				now := time.Now().UnixMicro()
				mustWriteSealedSegment(t, path, sealedFixture{
					minSeq: 1, maxSeq: 4, minWitnessedAt: now - 1000, maxWitnessedAt: now, eventCount: 4,
				})
				if mode == "compacted" {
					_, err := segment.Rewrite(path, func(ev *segment.Event) segment.RowDecision {
						if ev.Seq == 2 || ev.Seq == 4 {
							return segment.RowDrop
						}
						return segment.RowKeep
					}, segment.RewriteOptions{})
					require.NoError(t, err)
				}
				st, w = openWriterAtTip(t, dir, 5)
				t.Cleanup(func() { _ = w.Close(); _ = st.Close() })
			}
			m := mustOpenManifest(t, w.SegmentsDir())
			srv := coldProgressServer(t, st, w, m, 3)
			// No event matches, but the active/sealed scan must still finish,
			// including historical envelopes whose trailing rows were compacted.
			url := "ws" + strings.TrimPrefix(srv.URL, "http") + "?cursor=0&progress=true&kinds=identity"
			conn, resp, err := websocket.Dial(t.Context(), url, nil)
			require.NoError(t, err)
			defer func() { _ = conn.CloseNow() }()
			require.Equal(t, "true", resp.Header.Get("Jetstream-Progress"))
			readColdProgress(t, conn, 3, false)
			readColdProgress(t, conn, 4, true)
		})
	}
}

func TestHandlerV2_ProgressCrossesRegisteredVacancyAndReconnects(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	st, err := store.Open(dir, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	cfg := ingest.Config{
		SegmentsDir: filepath.Join(dir, "segments"), Store: st,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		MaxEventsPerBlock: 4, ReadLogRetentionBytes: 0, ReserveClientVisibleSeqs: true,
	}
	beforeCrash, err := ingest.Open(cfg)
	require.NoError(t, err)
	for range 2 {
		ev := segment.Event{Kind: segment.KindCreate, DID: "did:plc:before", Payload: []byte{0xa0}}
		require.NoError(t, beforeCrash.Append(t.Context(), &ev))
	}
	require.NoError(t, beforeCrash.Flush(t.Context()))
	// Abandon the first writer without Close, as the lease-recovery tests do:
	// the next Open registers the unused reserved suffix instead of reusing it.
	w, err := ingest.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	afterGap := segment.Event{Kind: segment.KindCreate, DID: "did:plc:after", Payload: []byte{0xa0}}
	require.NoError(t, w.Append(t.Context(), &afterGap))
	require.Greater(t, afterGap.Seq, uint64(3))
	require.NoError(t, w.Flush(t.Context()))
	m := mustOpenManifest(t, w.SegmentsDir())
	srv := coldProgressServer(t, st, w, m, 2)
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "?cursor=0&progress=true&kinds=identity"
	conn, _, err := websocket.Dial(t.Context(), url, nil)
	require.NoError(t, err)
	readColdProgress(t, conn, 2, false)
	readColdProgress(t, conn, afterGap.Seq, true)
	_ = conn.CloseNow()

	url = "ws" + strings.TrimPrefix(srv.URL, "http") + "?cursor=2&progress=true&kinds=identity"
	conn, _, err = websocket.Dial(t.Context(), url, nil)
	require.NoError(t, err)
	defer func() { _ = conn.CloseNow() }()
	readColdProgress(t, conn, afterGap.Seq, true)
}
