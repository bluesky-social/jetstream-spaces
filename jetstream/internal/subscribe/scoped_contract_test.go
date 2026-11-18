package subscribe

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/endpoint"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
)

func TestAggregateSubscriptionRejectsLegacyBeforeUpgrade(t *testing.T) {
	t.Parallel()
	for _, v2 := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy subscribe", true: "canonical subscription"}[v2], func(t *testing.T) {
			t.Parallel()
			store := newSteadyStateStore(t)
			tail, _ := newReadLogTail(t, 1<<20, noCold)
			srv := httptest.NewServer(NewHandler(Subscription{Tail: tail, Store: store, Logger: slog.Default(), V2: v2, Endpoints: endpoint.Spaces}))
			defer srv.Close()
			for _, query := range []string{"?protocolVersion=1", "?protocolVersion=2", "?protocolVersion=3", "?spaces=ignored"} {
				_, resp, err := dialV2Opts(t, t.Context(), srv, query, nil)
				require.Error(t, err)
				require.NotNil(t, resp)
				require.Equal(t, http.StatusBadRequest, resp.StatusCode)
				name, _ := xrpcErrorBody(t, resp)
				_ = resp.Body.Close()
				require.Equal(t, "InvalidRequest", name)
			}
			if v2 {
				conn, resp, err := dialV2Opts(t, t.Context(), srv, "", nil)
				require.NoError(t, err)
				require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
				require.Empty(t, resp.Header.Get("Jetstream-Protocol-Version"))
				_ = conn.CloseNow()
			} else {
				_, resp, err := dialV2Opts(t, t.Context(), srv, "", nil)
				require.Error(t, err)
				require.Equal(t, http.StatusBadRequest, resp.StatusCode)
				name, _ := xrpcErrorBody(t, resp)
				_ = resp.Body.Close()
				require.Equal(t, "InvalidRequest", name)
			}
		})
	}
}

func TestScopeLifecycleFilterComposition(t *testing.T) {
	t.Parallel()
	filter := mustParseV2(t, "dids=did:plc:chosen&collections=app.bsky.feed.post")
	global := &segment.Event{Kind: segment.KindScope, Space: "space", DID: ""}
	require.True(t, filter.Wants(global))
	require.True(t, filter.Wants(&segment.Event{Kind: segment.KindScope, Space: "space", DID: "did:plc:chosen"}))
	require.False(t, filter.Wants(&segment.Event{Kind: segment.KindScope, Space: "space", DID: "did:plc:other"}))
	commits := mustParseV2(t, "kinds=commit&dids=did:plc:chosen&collections=app.bsky.feed.post")
	require.False(t, commits.Wants(global))
	allKinds := mustParseV2(t, "kinds=commit&kinds=identity&kinds=account&kinds=sync&kinds=scope")
	require.True(t, allKinds.Wants(global))
}

func TestAggregateValidationPrecedesSourceReadiness(t *testing.T) {
	t.Parallel()
	store := newSteadyStateStore(t)
	tail, _ := newReadLogTail(t, 1<<20, noCold)
	var readinessCalls atomic.Int64
	srv := httptest.NewServer(NewHandler(Subscription{Tail: tail, Store: store, Logger: slog.Default(), V2: true, Endpoints: endpoint.Spaces,
		Ready: func(context.Context) error { readinessCalls.Add(1); return errors.New("scope purge in progress") },
	}))
	defer srv.Close()
	for _, query := range []string{"?protocolVersion=2", "?spaces=ignored", "?kinds=unsupported"} {
		_, resp, err := dialV2Opts(t, t.Context(), srv, query, nil)
		require.Error(t, err)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
		name, _ := xrpcErrorBody(t, resp)
		_ = resp.Body.Close()
		require.Equal(t, "InvalidRequest", name)
	}
	require.Zero(t, readinessCalls.Load())
	_, resp, err := dialV2Opts(t, t.Context(), srv, "", nil)
	require.Error(t, err)
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	name, _ := xrpcErrorBody(t, resp)
	_ = resp.Body.Close()
	require.Equal(t, "ServiceUnavailable", name)
	require.EqualValues(t, 1, readinessCalls.Load())
}

func TestAggregateSubscriptionRejectsForeignOrigin(t *testing.T) {
	t.Parallel()
	for _, family := range []endpoint.Family{endpoint.Public, endpoint.Spaces} {
		t.Run(map[endpoint.Family]string{endpoint.Public: "public", endpoint.Spaces: "private aggregate"}[family], func(t *testing.T) {
			t.Parallel()
			store := newSteadyStateStore(t)
			tail, _ := newReadLogTail(t, 1<<20, noCold)
			srv := httptest.NewServer(NewHandler(Subscription{Tail: tail, Store: store, Logger: slog.Default(), V2: true, Endpoints: family}))
			defer srv.Close()
			for _, origin := range []string{"https://foreign.example", srv.URL, ""} {
				headers := http.Header{}
				if origin != "" {
					headers.Set("Origin", origin)
				}
				conn, resp, err := dialV2Opts(t, t.Context(), srv, "", &websocket.DialOptions{HTTPHeader: headers})
				if family == endpoint.Spaces && origin == "https://foreign.example" {
					if conn != nil {
						_ = conn.CloseNow()
					}
					require.Error(t, err, "foreign page can bridge a private listener")
					require.Equal(t, http.StatusForbidden, resp.StatusCode)
					_ = resp.Body.Close()
					continue
				}
				require.NoError(t, err)
				require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
				_ = conn.CloseNow()
			}
		})
	}
}
