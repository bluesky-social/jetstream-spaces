package jetstream

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/subscribe"
	"github.com/coder/websocket"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/stretchr/testify/require"
)

type providerCase struct {
	name    string
	prefix  string
	options []Option
}

func providerCases() []providerCase {
	return []providerCase{
		{name: "public", prefix: "/xrpc/network.bsky.jetstream."},
		{name: "spaces", prefix: "/xrpc/network.bsky.jetstream.spaces.", options: []Option{WithSpaces()}},
	}
}

func TestProviderLiveRejectionsPreservePublicErrors(t *testing.T) {
	t.Parallel()
	for _, provider := range providerCases() {
		for _, rejection := range []struct {
			name   string
			status int
			cause  error
		}{
			{"CursorTooOld", http.StatusBadRequest, ErrLiveCursorTooOld},
			{"InvalidRequest", http.StatusBadRequest, errLiveInvalidRequest},
			{"AuthRequired", http.StatusForbidden, nil},
		} {
			t.Run(provider.name+"/"+rejection.name, func(t *testing.T) {
				t.Parallel()
				var attempts atomic.Int64
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					attempts.Add(1)
					if r.URL.Path != provider.prefix+"subscribeEvents" {
						t.Errorf("unexpected subscription path %q", r.URL.Path)
						http.NotFound(w, r)
						return
					}
					writeXRPCError(w, rejection.status, rejection.name)
				}))
				defer srv.Close()
				options := append([]Option{WithZstdCompression(false), WithLiveCursor(42)}, provider.options...)
				client, err := Subscribe(srv.URL, options...)
				require.NoError(t, err)
				defer func() { _ = client.Close() }()
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				var failures []error
				for batch, err := range client.Events(ctx) {
					require.Nil(t, batch)
					failures = append(failures, err)
				}
				require.Len(t, failures, 1)
				require.ErrorIs(t, failures[0], ErrFatal)
				if rejection.cause != nil {
					require.ErrorIs(t, failures[0], rejection.cause)
				}
				if errors.Is(rejection.cause, ErrLiveCursorTooOld) {
					var cursorErr *CursorTooOldError
					require.ErrorAs(t, failures[0], &cursorErr)
				}
				var rpcErr *xrpc.Error
				require.ErrorAs(t, failures[0], &rpcErr)
				require.Equal(t, rejection.name, rpcErr.Name)
				require.Equal(t, rejection.status, rpcErr.StatusCode)
				u, err := url.Parse(srv.URL)
				require.NoError(t, err)
				require.Equal(t, u.Host, rpcErr.Host)
				require.EqualValues(t, 1, attempts.Load(), "a rejected immutable request must not reconnect")
			})
		}
	}
}

func TestProviderBadFramesKeepConnectionAndBlockCoverage(t *testing.T) {
	t.Parallel()
	for _, provider := range providerCases() {
		for _, bad := range []struct {
			name      string
			frame     string
			wantError bool
		}{
			{"malformed", `{"$type":"message","payload":`, true},
			{"unknown", `{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#future"}}`, false},
		} {
			t.Run(provider.name+"/"+bad.name, func(t *testing.T) {
				t.Parallel()
				var connections atomic.Int64
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != provider.prefix+"subscribeEvents" {
						t.Errorf("unexpected subscription path %q", r.URL.Path)
						http.NotFound(w, r)
						return
					}
					connections.Add(1)
					w.Header().Set("Jetstream-Progress", "true")
					w.Header().Set(protocolVersionHeader, "2")
					conn, err := websocket.Accept(w, r, nil)
					if err != nil {
						return
					}
					defer func() { _ = conn.CloseNow() }()
					for _, frame := range []string{
						bad.frame,
						liveCommitFrameJSON(1, "did:plc:a", "app.bsky.feed.post", "one"),
						`{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#progress","throughSeq":2,"caughtUp":true}}`,
						liveCommitFrameJSON(3, "did:plc:a", "app.bsky.feed.post", "three"),
					} {
						if err := conn.Write(r.Context(), websocket.MessageText, []byte(frame)); err != nil {
							return
						}
					}
					_, _, _ = conn.Read(r.Context())
				}))
				defer srv.Close()
				options := append([]Option{WithZstdCompression(false), WithProgress(), WithBatchSize(1)}, provider.options...)
				client, err := Subscribe(srv.URL, options...)
				require.NoError(t, err)
				defer func() { _ = client.Close() }()
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				var cursors []uint64
				var failures []error
				for batch, err := range client.Events(ctx) {
					if err != nil {
						require.False(t, errors.Is(err, ErrFatal))
						failures = append(failures, err)
						continue
					}
					_, hasCoverage := batch.Progress()
					require.False(t, hasCoverage, "skipped data must not certify the later progress frame")
					cursors = append(cursors, batch.LastCursor())
					if batch.LastCursor() == 3 {
						break
					}
				}
				require.Equal(t, []uint64{1, 3}, cursors)
				if bad.wantError {
					require.Len(t, failures, 1)
				} else {
					require.Empty(t, failures)
				}
				require.EqualValues(t, 1, connections.Load(), "a consumed bad frame must not reconnect")
			})
		}
	}
}

func TestProviderRejectedDictionaryFallsBackWithErrorChain(t *testing.T) {
	t.Parallel()
	for _, provider := range providerCases() {
		t.Run(provider.name, func(t *testing.T) {
			t.Parallel()
			var dictionaries, connections atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "" {
					t.Errorf("archive credential sent to %s", r.URL.Path)
					http.Error(w, "unexpected archive credential", http.StatusForbidden)
					return
				}
				switch r.URL.Path {
				case provider.prefix + "getZstdDictionary":
					dictionaries.Add(1)
					_, _ = w.Write(subscribe.DictionaryV2())
				case provider.prefix + "subscribeEvents":
					connections.Add(1)
					if r.URL.Query().Has("zstdDictionary") {
						writeXRPCError(w, http.StatusBadRequest, "UnknownZstdDictionary")
						return
					}
					w.Header().Set(protocolVersionHeader, "2")
					conn, err := websocket.Accept(w, r, nil)
					if err != nil {
						return
					}
					defer func() { _ = conn.CloseNow() }()
					if err := conn.Write(r.Context(), websocket.MessageText,
						[]byte(liveCommitFrameJSON(1, "did:plc:a", "app.bsky.feed.post", "after-rejection"))); err != nil {
						return
					}
					_, _, _ = conn.Read(r.Context())
				default:
					t.Errorf("unexpected provider request %s", r.URL)
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			options := append([]Option{WithBatchSize(1), WithAPIKey("archive-only-key")}, provider.options...)
			client, err := Subscribe(srv.URL, options...)
			require.NoError(t, err)
			defer func() { _ = client.Close() }()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			var failures []error
			var delivered bool
			for batch, err := range client.Events(ctx) {
				if err != nil {
					failures = append(failures, err)
					continue
				}
				require.Equal(t, "after-rejection", batch.Events()[0].Commit.Rkey)
				delivered = true
				break
			}
			require.True(t, delivered)
			require.Len(t, failures, 1)
			require.ErrorIs(t, failures[0], errLiveDictRejected)
			require.NotErrorIs(t, failures[0], ErrFatal)
			require.Contains(t, failures[0].Error(), "jetstream: live tail reconnecting: ")
			var rpcErr *xrpc.Error
			require.ErrorAs(t, failures[0], &rpcErr)
			require.Equal(t, "UnknownZstdDictionary", rpcErr.Name)
			require.Equal(t, http.StatusBadRequest, rpcErr.StatusCode)
			u, err := url.Parse(srv.URL)
			require.NoError(t, err)
			require.Equal(t, u.Host, rpcErr.Host)
			require.EqualValues(t, 2, dictionaries.Load(), "refetch must precede fallback when the rejected ID is unchanged")
			require.EqualValues(t, 2, connections.Load(), "do not retry the rejected dictionary ID")
		})
	}
}
