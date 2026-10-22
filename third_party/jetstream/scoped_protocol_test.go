package jetstream

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream/internal/subscribe"
	"github.com/bluesky-social/jetstream/internal/xrpcapi"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/coder/websocket"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

func scopedRows(t *testing.T) []segment.Event {
	t.Helper()
	const author = "did:plc:author"
	const spaceA = "at://did:plc:authority/com.atproto.space.space/a"
	const spaceB = "at://did:plc:authority/com.atproto.space.space/b"
	rows := make([]segment.Event, 0, 9)
	for _, space := range []string{spaceA, spaceB} {
		payload, err := cbor.Marshal(map[string]any{"$type": "app.bsky.feed.post", "text": "original " + space})
		require.NoError(t, err)
		rows = append(rows, segment.Event{Kind: segment.KindCreate, Space: space, DID: author,
			Collection: "app.bsky.feed.post", Rkey: "same-original-key", Rev: "3l3qo2vutsw2b", Payload: payload})
	}
	syncPayload, err := (&comatproto.SyncSubscribeRepos_Sync{DID: author, Rev: "3l3qo2vutsw2b"}).MarshalCBOR()
	require.NoError(t, err)
	rows = append(rows, segment.Event{Kind: segment.KindSync, Space: spaceA, DID: author, Rev: "3l3qo2vutsw2b", Payload: syncPayload})
	removed, err := segment.MarshalScope(segment.ScopeData{Operation: "repoRemoved", Cause: "authorityWithdrawal", LastKnownRev: "3l3qo2vutsw2b"})
	require.NoError(t, err)
	rows = append(rows, segment.Event{Kind: segment.KindScope, Space: spaceA, DID: author, Payload: removed})
	deleted, err := segment.MarshalScope(segment.ScopeData{Operation: "spaceDeleted", Cause: "authorityDeleted", LastKnownRev: "last-observed"})
	require.NoError(t, err)
	rows = append(rows, segment.Event{Kind: segment.KindScope, Space: spaceB, Payload: deleted})
	unrelated := rows[0]
	unrelated.DID = "did:plc:unrelated"
	rows = append(rows, unrelated)
	rows = append(rows, segment.Event{Kind: segment.KindSync, Space: spaceB, DID: author, Rev: "3l3qo2vutsw2b", Payload: syncPayload})
	rows = append(rows, segment.Event{Kind: segment.KindScope, Space: spaceA, Payload: deleted})
	last := rows[1]
	last.Rkey = "after-live-reset"
	rows = append(rows, last)
	for i := range rows {
		rows[i].Seq = uint64(i + 1)
		rows[i].WitnessedAt = 1_730_000_000_000_000 + int64(i)
	}
	return rows
}

func TestStandardClientAppWideV2ArchiveAndCompressedLive(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"segment", "blocks"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			rows := scopedRows(t)
			dir := t.TempDir()
			writer, err := segment.New(segment.Config{Path: filepath.Join(dir, ingest.SegmentFilename(0)), MaxEventsPerBlock: 1, FormatVersion: segment.FormatVersion2})
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close() })
			for _, row := range rows[:6] {
				full, err := writer.Append(row)
				require.NoError(t, err)
				if full {
					require.NoError(t, writer.Flush())
				}
			}
			_, err = writer.Seal()
			require.NoError(t, err)
			m, err := manifest.Open(manifest.Options{SegmentsDir: dir, Logger: slog.Default()})
			require.NoError(t, err)
			require.NoError(t, m.Wait(t.Context()))
			threshold := 0.5
			if mode == "blocks" {
				threshold = 1
			}
			archive := xrpcapi.New(xrpcapi.Config{Src: m, RequiredProtocolVersion: 2,
				Plan:       xrpcapi.PlanConfig{MaxDIDs: 10000, MaxCollections: 100, WholeSegmentThreshold: threshold},
				Dictionary: xrpcapi.DictionaryConfig{ID: subscribe.DictionaryV2ID, Bytes: subscribe.DictionaryV2()}})
			var capabilities, segments, blocks, upgrades atomic.Int64
			mux := http.NewServeMux()
			mux.Handle("/xrpc/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/xrpc/network.bsky.jetstream.getCapabilities":
					capabilities.Add(1)
				case "/xrpc/network.bsky.jetstream.getSegment":
					segments.Add(1)
					require.Equal(t, "2", r.URL.Query().Get("protocolVersion"))
				case "/xrpc/network.bsky.jetstream.getBlock":
					blocks.Add(1)
					require.Equal(t, "2", r.URL.Query().Get("protocolVersion"))
				}
				archive.Handler().ServeHTTP(w, r)
			}))
			mux.HandleFunc("/xrpc/network.bsky.jetstream.subscribeEvents", func(w http.ResponseWriter, r *http.Request) {
				upgrades.Add(1)
				require.Equal(t, "2", r.URL.Query().Get("protocolVersion"))
				require.Equal(t, "6", r.URL.Query().Get("cursor"))
				require.Equal(t, strconv.FormatUint(uint64(subscribe.DictionaryV2ID), 10), r.URL.Query().Get("zstdDictionary"))
				w.Header().Set(protocolVersionHeader, "2")
				conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"xrpc.v1.json"}})
				if err != nil {
					return
				}
				defer func() { _ = conn.CloseNow() }()
				encoder, err := zstd.NewWriter(nil, zstd.WithEncoderDict(subscribe.DictionaryV2()), zstd.WithEncoderConcurrency(1))
				require.NoError(t, err)
				defer encoder.Close()
				for i := 6; i < len(rows); i++ {
					frame, err := subscribe.EncodeV2(&rows[i])
					require.NoError(t, err)
					if err := conn.Write(r.Context(), websocket.MessageBinary, encoder.EncodeAll(frame, nil)); err != nil {
						return
					}
				}
				_, _, _ = conn.Read(r.Context())
			})
			srv := httptest.NewServer(mux)
			t.Cleanup(srv.Close)
			client, err := Subscribe(srv.URL, WithAfterSeq(0), WithBatchSize(1),
				WithDIDs([]string{"did:plc:author"}), WithCollections([]string{"app.bsky.feed.post"}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var got []Event
			for batch, err := range client.Events(ctx) {
				require.NoError(t, err)
				got = append(got, batch.Events()...)
				if batch.LastCursor() == 9 {
					break
				}
			}
			require.Len(t, got, 8)
			require.NotEqual(t, got[0].Space, got[1].Space)
			require.Equal(t, got[0].DID, got[1].DID)
			require.Equal(t, "same-original-key", got[0].Commit.Rkey)
			for _, event := range got {
				source := rows[event.Seq-1]
				require.Equal(t, source.Space, event.Space)
				require.Equal(t, source.DID, event.DID)
				if event.Commit != nil {
					require.Equal(t, source.Collection, event.Commit.Collection)
					require.Equal(t, source.Rkey, event.Commit.Rkey)
					require.Equal(t, source.Rev, event.Commit.Rev)
					require.Equal(t, source.Payload, event.Commit.RecordCBOR)
					require.Equal(t, "original "+event.Space, event.Commit.Record["text"])
					require.Equal(t, cbor.ComputeCID(cbor.CodecDagCBOR, source.Payload).String(), event.Commit.CID)
				}
			}
			require.Equal(t, rows[2].Space, got[2].Space)
			require.Equal(t, KindSync, got[2].Kind)
			require.Equal(t, &Scope{Operation: "repoRemoved", Cause: "authorityWithdrawal", LastKnownRev: "3l3qo2vutsw2b"}, got[3].Scope)
			require.Equal(t, &Scope{Operation: "spaceDeleted", Cause: "authorityDeleted", LastKnownRev: "last-observed"}, got[4].Scope)
			require.Empty(t, got[4].DID)
			require.Equal(t, KindSync, got[5].Kind)
			require.Equal(t, rows[6].Space, got[5].Space)
			require.Equal(t, got[4].Scope, got[6].Scope)
			require.Empty(t, got[6].DID)
			require.EqualValues(t, 1, capabilities.Load())
			require.EqualValues(t, 1, upgrades.Load())
			if mode == "blocks" {
				require.Zero(t, segments.Load())
				require.Positive(t, blocks.Load())
			} else {
				require.Positive(t, segments.Load())
				require.Zero(t, blocks.Load())
			}
		})
	}
}

func TestCapabilityDiscoveryFallbackIsDefinitiveOnly(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		status int
		body   string
		legacy bool
	}{
		{"legacy method missing", 501, `{"error":"MethodNotImplemented"}`, true},
		{"generic 404", 404, `{"error":"NotFound"}`, false},
		{"authentication failure", 401, `{"error":"AuthRequired"}`, false},
		{"malformed success", 200, `{}`, false},
		{"unsupported required version", 200, `{"protocolVersions":[3],"formatVersions":[2],"requiredProtocolVersion":3,"eventKinds":["commit","scope"]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var requests atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			p, err := negotiateProtocol(t.Context(), &xrpc.Client{Host: srv.URL})
			if tc.legacy {
				require.NoError(t, err)
				require.Zero(t, p.version)
			} else {
				require.Error(t, err)
			}
			require.EqualValues(t, 1, requests.Load())
		})
	}
}

func TestNegotiatedHeaderFailureIsConsumerVisible(t *testing.T) {
	t.Parallel()
	var upgrades atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("/xrpc/network.bsky.jetstream.getCapabilities", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"protocolVersions": []int{1, 2}, "formatVersions": []int{1, 2}, "requiredProtocolVersion": 2, "eventKinds": []string{"commit", "identity", "account", "sync", "scope"}})
	})
	mux.HandleFunc("/xrpc/network.bsky.jetstream.subscribeEvents", func(w http.ResponseWriter, r *http.Request) {
		upgrades.Add(1)
		conn, err := websocket.Accept(w, r, nil)
		if err == nil {
			defer func() { _ = conn.CloseNow() }()
			_, _, _ = conn.Read(r.Context())
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	client, err := Subscribe(srv.URL, WithZstdCompression(false))
	require.NoError(t, err)
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var errorsSeen int
	for batch, err := range client.Events(ctx) {
		require.Nil(t, batch)
		require.ErrorIs(t, err, ErrFatal)
		require.ErrorContains(t, err, protocolVersionHeader)
		errorsSeen++
	}
	require.Equal(t, 1, errorsSeen)
	require.EqualValues(t, 1, upgrades.Load())
}

func TestLiveConnectedDoesNotRequireFirstEvent(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if serveLegacyCapabilities(w, r) {
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		_, _, _ = conn.Read(r.Context())
	}))
	defer srv.Close()
	client, err := Subscribe(srv.URL, WithZstdCompression(false))
	require.NoError(t, err)
	defer func() { _ = client.Close() }()
	require.False(t, client.Stats().LiveConnected)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for batch, err := range client.Events(t.Context()) {
			if err != nil || batch != nil {
				t.Errorf("quiet connection unexpectedly produced batch=%v error=%v", batch, err)
				return
			}
		}
	}()
	require.Eventually(t, func() bool { return client.Stats().LiveConnected }, time.Second, time.Millisecond)
	require.NoError(t, client.Close())
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("closed quiet client did not stop")
	}
	require.False(t, client.Stats().LiveConnected)
}

func TestRawBlockHeaderAndBodyVersionFailuresSurfaceOnce(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		protocolHeader string
		formatHeader   string
		bodyVersion    uint16
	}{
		{"wrong protocol header", "1", "2", 1},
		{"wrong format header", "2", "1", 1},
		{"body disagrees with metadata", "2", "2", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			row := segment.Event{Seq: 1, WitnessedAt: 1, Kind: segment.KindCreate, DID: "did:plc:a", Collection: "app.bsky.feed.post", Rkey: "r", Rev: "r", Payload: []byte{0xa0}}
			frame, err := segment.EncodeBlockFrameVersion([]segment.Event{row}, tc.bodyVersion)
			require.NoError(t, err)
			var requests atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				w.Header().Set(protocolVersionHeader, tc.protocolHeader)
				w.Header().Set(formatVersionHeader, tc.formatHeader)
				_, _ = w.Write(frame)
			}))
			defer srv.Close()
			p := negotiatedProtocol{version: 2, formats: (1 << 1) | (1 << 2)}
			d := newDownloader(versionedXRPC(&xrpc.Client{Host: srv.URL}, p), 1, nil)
			d.protocolVersion = 2
			d.formats = p.formats
			var failures int
			err = d.Download(t.Context(), []planEntry{{SegmentName: "seg_0000000000.jss", FormatVersion: 2, Mode: modeBlocks, Blocks: []blockRange{{First: 0, Last: 0}}}}, func(result entryResult) bool {
				require.Empty(t, result.Events)
				require.Error(t, result.Err)
				failures++
				return true
			})
			require.NoError(t, err)
			require.Equal(t, 1, failures)
			require.EqualValues(t, 1, requests.Load())
		})
	}
}
