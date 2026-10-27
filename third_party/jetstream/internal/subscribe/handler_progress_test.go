package subscribe

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/api/jetstream"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/coder/websocket"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

func TestParseQueryV2_Progress(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		query string
		want  bool
		bad   bool
	}{
		{"", false, false},
		{"progress=false", false, false},
		{"progress=true", true, false},
		{"progress=", false, true},
		{"progress=1", false, true},
		{"progress=True", false, true},
		{"progress=banana", false, true},
		{"progress=true&progress=false", false, true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			t.Parallel()
			q, err := url.ParseQuery(tc.query)
			require.NoError(t, err)
			f, err := ParseQueryV2(q)
			if tc.bad {
				require.ErrorIs(t, err, ErrInvalidOptions)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, f.progress)
		})
	}
}

func TestEncodeV2Progress_TypedZeroAndCaughtUp(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		through  uint64
		caughtUp bool
	}{{0, false}, {0, true}, {42, false}, {42, true}} {
		frame, err := EncodeV2Progress(tc.through, tc.caughtUp)
		require.NoError(t, err)
		payload := unwrapV2Frame(t, frame)
		require.Equal(t, "network.bsky.jetstream.subscribeEvents#progress", payload["$type"])
		require.Equal(t, float64(tc.through), payload["throughSeq"])
		require.Equal(t, tc.caughtUp, payload["caughtUp"])
		require.NotContains(t, payload, "seq")
		require.NotContains(t, payload, "time")
		body, err := json.Marshal(payload)
		require.NoError(t, err)
		var msg jetstream.JetstreamSubscribeEvents_Message
		require.NoError(t, msg.UnmarshalJSON(body))
		progress := msg.JetstreamSubscribeEvents_Progress.Val()
		require.NotNil(t, progress)
		require.Equal(t, int64(tc.through), progress.ThroughSeq)
		require.Equal(t, tc.caughtUp, progress.CaughtUp)
	}
	_, err := EncodeV2Progress(uint64(math.MaxInt64)+1, true)
	require.Error(t, err)
}

func newProgressReplayHandler(t *testing.T, tail *Tail, writer *ingest.Writer, allow func(*segment.Event) bool) http.Handler {
	t.Helper()
	m, err := manifest.Open(manifest.Options{
		SegmentsDir: writer.SegmentsDir(),
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	return NewHandler(Subscription{
		Tail: tail, Store: newSteadyStateStore(t), Manifest: m, Writer: writer,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		V2:     true, Lookback: 36 * time.Hour, AllowEvent: allow,
	})
}

func requireProgressFrame(t *testing.T, frame []byte, through uint64, caughtUp bool) {
	t.Helper()
	payload := unwrapV2Frame(t, frame)
	require.Equal(t, "network.bsky.jetstream.subscribeEvents#progress", payload["$type"])
	require.Equal(t, float64(through), payload["throughSeq"])
	require.Equal(t, caughtUp, payload["caughtUp"])
	require.NotContains(t, payload, "seq")
}

func TestHandlerV2_ProgressAcknowledgement(t *testing.T) {
	t.Parallel()
	srv, tail := newV2Server(t)
	for _, query := range []string{"", "?progress=false", "?progress=true"} {
		conn, resp, err := dialV2Opts(t, t.Context(), srv, query, &websocket.DialOptions{Subprotocols: []string{"xrpc.v1.json"}})
		require.NoError(t, err)
		require.Equal(t, "xrpc.v1.json", conn.Subprotocol())
		want := ""
		if query == "?progress=true" {
			want = "true"
			requireProgressFrame(t, readOneFrame(t, t.Context(), conn), 0, true)
		}
		require.Equal(t, want, resp.Header.Get("Jetstream-Progress"))
		_ = conn.CloseNow()
	}

	for _, query := range []string{"?progress=invalid", "?progress=true&kinds=invalid"} {
		_, resp, err := dialV2Opts(t, t.Context(), srv, query, nil)
		require.Error(t, err)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
		require.Empty(t, resp.Header.Get("Jetstream-Progress"))
		_ = resp.Body.Close()
	}
	resp, err := http.Get(srv.URL + "?progress=true")
	require.NoError(t, err)
	require.Equal(t, http.StatusUpgradeRequired, resp.StatusCode)
	require.Empty(t, resp.Header.Get("Jetstream-Progress"), "failed websocket handshakes must not acknowledge support")
	_ = resp.Body.Close()

	legacy := httptest.NewServer(NewHandler(Subscription{Tail: tail, Store: newSteadyStateStore(t), Logger: slog.Default()}))
	defer legacy.Close()
	_, resp, err = dialV2Opts(t, t.Context(), legacy, "?progress=true", nil)
	require.Error(t, err)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.Empty(t, resp.Header.Get("Jetstream-Progress"))
	_ = resp.Body.Close()
}

func TestHandlerV2_ProgressUsesNegotiatedCompression(t *testing.T) {
	t.Parallel()
	srv, _ := newV2Server(t)
	query := fmt.Sprintf("?progress=true&zstdDictionary=%d", DictionaryV2ID)
	conn, resp, err := dialV2Opts(t, t.Context(), srv, query, nil)
	require.NoError(t, err)
	defer func() { _ = conn.CloseNow() }()
	require.Equal(t, "true", resp.Header.Get("Jetstream-Progress"))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	messageType, frame, err := conn.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, websocket.MessageBinary, messageType)
	decoder, err := zstd.NewReader(nil, zstd.WithDecoderDicts(subscribeEventsDictionary))
	require.NoError(t, err)
	defer decoder.Close()
	frame, err = decoder.DecodeAll(frame, nil)
	require.NoError(t, err)
	requireProgressFrame(t, frame, 0, true)
}

func TestHandlerV2_ProgressEmptyThenLive(t *testing.T) {
	t.Parallel()
	tail, writer := newReadLogTail(t, 1<<20, noCold)
	tail.readBatch = 8
	srv := httptest.NewServer(newProgressReplayHandler(t, tail, writer, nil))
	defer srv.Close()
	conn, _, err := dialV2Opts(t, t.Context(), srv, "?cursor=0&progress=true", nil)
	require.NoError(t, err)
	defer func() { _ = conn.CloseNow() }()
	requireProgressFrame(t, readOneFrame(t, t.Context(), conn), 0, true)
	waitForTailBlocked(t, tail)
	var seq uint64
	publishIdentity(t, tail, &seq, "did:plc:live", 1)
	payload := unwrapV2Frame(t, readOneFrame(t, t.Context(), conn))
	require.Equal(t, float64(1), payload["seq"])
	requireProgressFrame(t, readOneFrame(t, t.Context(), conn), 1, true)
}

func TestHandlerV2_ProgressActiveFilteredAndPrivatePrefixes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		query     string
		allow     func(*segment.Event) bool
		wantFirst bool
	}{
		{"filtered suffix", "&collections=app.bsky.feed.post&dids=did:plc:chosen", nil, true},
		{"all filtered", "&dids=did:plc:absent", nil, false},
		{"all private", "", func(*segment.Event) bool { return false }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tail, writer := newReadLogTail(t, 1<<20, noCold)
			tail.readBatch = 2
			var seq uint64
			publishCommit(t, tail, &seq, "did:plc:chosen", "app.bsky.feed.post", 1)
			publishCommit(t, tail, &seq, "did:plc:other", "app.bsky.feed.post", 2)
			publishCommit(t, tail, &seq, "did:plc:chosen", "app.bsky.feed.like", 3)
			srv := httptest.NewServer(newProgressReplayHandler(t, tail, writer, tc.allow))
			defer srv.Close()
			conn, _, err := dialV2Opts(t, t.Context(), srv, "?cursor=0&progress=true"+tc.query, nil)
			require.NoError(t, err)
			defer func() { _ = conn.CloseNow() }()
			if tc.wantFirst {
				payload := unwrapV2Frame(t, readOneFrame(t, t.Context(), conn))
				require.Equal(t, float64(1), payload["seq"])
			}
			requireProgressFrame(t, readOneFrame(t, t.Context(), conn), 2, false)
			requireProgressFrame(t, readOneFrame(t, t.Context(), conn), 3, true)
		})
	}
}

func TestHandlerV2_ProgressFutureCursorUsesActualTip(t *testing.T) {
	t.Parallel()
	for _, rows := range []int{0, 2} {
		t.Run(fmt.Sprint(rows), func(t *testing.T) {
			t.Parallel()
			tail, writer := newReadLogTail(t, 1<<20, noCold)
			var seq uint64
			for i := range rows {
				publishIdentity(t, tail, &seq, "did:plc:before", int64(i+1))
			}
			srv := httptest.NewServer(newProgressReplayHandler(t, tail, writer, nil))
			defer srv.Close()
			conn, _, err := dialV2Opts(t, t.Context(), srv, "?cursor=999999&progress=true", nil)
			require.NoError(t, err)
			defer func() { _ = conn.CloseNow() }()
			requireProgressFrame(t, readOneFrame(t, t.Context(), conn), uint64(rows), true)
		})
	}
}

type progressPublishOnUpgrade struct {
	http.ResponseWriter
	publish func()
}

func (w progressPublishOnUpgrade) WriteHeader(status int) {
	if status == http.StatusSwitchingProtocols {
		w.publish()
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w progressPublishOnUpgrade) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func TestHandlerV2_ProgressPinsLiveEdgeBeforeUpgrade(t *testing.T) {
	t.Parallel()
	tail, writer := newReadLogTail(t, 1<<20, noCold)
	tail.readBatch = 8
	h := newProgressReplayHandler(t, tail, writer, nil)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(progressPublishOnUpgrade{w, func() {
			var seq uint64
			publishIdentity(t, tail, &seq, "did:plc:after-pin", 1)
		}}, r)
	}))
	defer srv.Close()
	conn, _, err := dialV2Opts(t, t.Context(), srv, "?progress=true", nil)
	require.NoError(t, err)
	defer func() { _ = conn.CloseNow() }()
	// The upgrade-time write is beyond the initial empty target. It cannot
	// change the first certificate or be lost by moving the from-tip start.
	requireProgressFrame(t, readOneFrame(t, t.Context(), conn), 0, true)
	payload := unwrapV2Frame(t, readOneFrame(t, t.Context(), conn))
	require.Equal(t, float64(1), payload["seq"])
	requireProgressFrame(t, readOneFrame(t, t.Context(), conn), 1, true)
}

func TestTail_ReadThroughPinsHotAndColdBoundaries(t *testing.T) {
	t.Parallel()
	tail, writer := newReadLogTail(t, 1<<20, noCold)
	for range 2 {
		appendToWriter(t, writer, &segment.Event{Kind: segment.KindCreate, DID: "did:plc:hot", Payload: []byte{0xa0}})
	}
	stop := tail.Tip()
	appendToWriter(t, writer, &segment.Event{Kind: segment.KindCreate, DID: "did:plc:hot", Payload: []byte{0xa0}})
	batch, next, err := tail.readThrough(t.Context(), 1, 100, stop)
	require.NoError(t, err)
	require.Len(t, batch, 2)
	require.Equal(t, stop, next)
	batch, next, err = tail.readThrough(t.Context(), next, 100, stop)
	require.NoError(t, err)
	require.Empty(t, batch)
	require.Equal(t, stop, next)

	cold := newTail(tailConfig{
		nextSeq: func() uint64 { return 20 },
		cold: func(context.Context, uint64, int) ([]*Entry, uint64, error) {
			return []*Entry{newEntry(&segment.Event{Seq: 2}), newEntry(&segment.Event{Seq: 12})}, 20, nil
		},
	})
	batch, next, err = cold.readThrough(t.Context(), 1, 100, 10)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.Equal(t, uint64(2), batch[0].Event.Seq)
	require.Equal(t, uint64(10), next, "vacancy/compaction jumps cannot certify beyond the pin")
	_, _, err = tail.readThrough(t.Context(), stop+100, 100, stop)
	require.Error(t, err, "a caller's future cursor cannot certify unscanned coverage")
}

func TestHandlerV2_ProgressAbortsRatherThanCertifiesFailedEvent(t *testing.T) {
	t.Parallel()
	for _, failure := range []string{"CBOR", "skip sentinel", "compression", "size"} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()
			tail, writer := newReadLogTail(t, 1<<20, noCold)
			tail.readBatch = 8
			var seq uint64
			publishCommit(t, tail, &seq, "did:plc:ok", "app.bsky.feed.post", 1)
			if failure == "size" {
				publishOversizeCommit(t, tail, &seq, "did:plc:bad", "app.bsky.feed.post", 2)
			} else {
				publishCommit(t, tail, &seq, "did:plc:bad", "app.bsky.feed.post", 2)
			}
			publishCommit(t, tail, &seq, "did:plc:suffix", "app.bsky.feed.post", 3)
			entries, _, ok, _ := writer.ReadLog().ReadFrom(2, 1)
			require.True(t, ok)
			entry := entryFromReadLog(entries[0])
			query := "?cursor=0&progress=true"
			switch failure {
			case "CBOR":
				entry.Event.Payload = []byte{0xff}
			case "skip sentinel":
				entry.encodeV2Fn = func(*segment.Event) ([]byte, error) { return nil, errSkipEvent }
			case "compression":
				entry.compressedV2Once.Do(func() { entry.compressedV2Err = errors.New("compression failed") })
				query += fmt.Sprintf("&zstdDictionary=%d", DictionaryV2ID)
			case "size":
				query += "&maxMessageSizeBytes=1024"
			}
			srv := httptest.NewServer(newProgressReplayHandler(t, tail, writer, nil))
			defer srv.Close()
			conn, _, err := dialV2Opts(t, t.Context(), srv, query, nil)
			require.NoError(t, err)
			defer func() { _ = conn.CloseNow() }()
			read := func() []byte { return readOneFrame(t, t.Context(), conn) }
			if failure == "compression" {
				decoder, err := zstd.NewReader(nil, zstd.WithDecoderDicts(subscribeEventsDictionary))
				require.NoError(t, err)
				defer decoder.Close()
				read = func() []byte {
					frame, err := decoder.DecodeAll(readOneFrame(t, t.Context(), conn), nil)
					require.NoError(t, err)
					return frame
				}
			}
			payload := unwrapV2Frame(t, read())
			require.Equal(t, float64(1), payload["seq"])
			var terminal struct {
				Type  string `json:"$type"`
				Error string `json:"error"`
			}
			require.NoError(t, json.Unmarshal(read(), &terminal))
			require.Equal(t, "error", terminal.Type, "a failure must not be followed by #progress")
			require.Equal(t, "InternalError", terminal.Error)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, _, err = conn.Read(ctx)
			require.Error(t, err)
		})
	}
}

func TestHandlerV2_DefaultStillSkipsBadEvent(t *testing.T) {
	t.Parallel()
	tail, writer := newReadLogTail(t, 1<<20, noCold)
	tail.readBatch = 8
	var seq uint64
	publishCommit(t, tail, &seq, "did:plc:first", "app.bsky.feed.post", 1)
	appendSeq(t, tail, &seq, &segment.Event{Kind: segment.KindCreate, DID: "did:plc:bad", Payload: []byte{0xff}})
	publishCommit(t, tail, &seq, "did:plc:last", "app.bsky.feed.post", 3)
	srv := httptest.NewServer(newProgressReplayHandler(t, tail, writer, nil))
	defer srv.Close()
	conn, resp, err := dialV2Opts(t, t.Context(), srv, "?cursor=0", nil)
	require.NoError(t, err)
	defer func() { _ = conn.CloseNow() }()
	require.Empty(t, resp.Header.Get("Jetstream-Progress"))
	for _, want := range []float64{1, 3} {
		payload := unwrapV2Frame(t, readOneFrame(t, t.Context(), conn))
		require.Equal(t, want, payload["seq"])
	}
}
