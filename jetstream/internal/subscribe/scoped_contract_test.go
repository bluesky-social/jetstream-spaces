package subscribe

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/space-sync/jetstream/segment"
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
			srv := httptest.NewServer(NewHandler(Subscription{Tail: tail, Store: store, Logger: slog.Default(), V2: v2, RequiredProtocolVersion: 2}))
			defer srv.Close()
			for _, query := range []string{"", "?protocolVersion=1", "?protocolVersion=3", "?protocolVersion=2&spaces=ignored"} {
				_, resp, err := dialV2Opts(t, t.Context(), srv, query, nil)
				require.Error(t, err)
				require.NotNil(t, resp)
				require.Equal(t, http.StatusBadRequest, resp.StatusCode)
				name, _ := xrpcErrorBody(t, resp)
				_ = resp.Body.Close()
				require.Equal(t, "InvalidRequest", name)
			}
			if v2 {
				conn, resp, err := dialV2Opts(t, t.Context(), srv, "?protocolVersion=2", nil)
				require.NoError(t, err)
				require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
				require.Equal(t, "2", resp.Header.Get("Jetstream-Protocol-Version"))
				_ = conn.CloseNow()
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
	srv := httptest.NewServer(NewHandler(Subscription{Tail: tail, Store: store, Logger: slog.Default(), V2: true, RequiredProtocolVersion: 2,
		Ready: func(context.Context) error { readinessCalls.Add(1); return errors.New("scope purge in progress") },
	}))
	defer srv.Close()
	for _, query := range []string{"", "?protocolVersion=1", "?protocolVersion=2&spaces=ignored", "?protocolVersion=2&kinds=unsupported"} {
		_, resp, err := dialV2Opts(t, t.Context(), srv, query, nil)
		require.Error(t, err)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
		name, _ := xrpcErrorBody(t, resp)
		_ = resp.Body.Close()
		require.Equal(t, "InvalidRequest", name)
	}
	require.Zero(t, readinessCalls.Load())
	_, resp, err := dialV2Opts(t, t.Context(), srv, "?protocolVersion=2", nil)
	require.Error(t, err)
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	name, _ := xrpcErrorBody(t, resp)
	_ = resp.Body.Close()
	require.Equal(t, "ServiceUnavailable", name)
	require.EqualValues(t, 1, readinessCalls.Load())
}

func TestAggregateSubscriptionRejectsForeignOrigin(t *testing.T) {
	t.Parallel()
	for _, required := range []int{1, 2} {
		t.Run(map[int]string{1: "public", 2: "private aggregate"}[required], func(t *testing.T) {
			t.Parallel()
			store := newSteadyStateStore(t)
			tail, _ := newReadLogTail(t, 1<<20, noCold)
			srv := httptest.NewServer(NewHandler(Subscription{Tail: tail, Store: store, Logger: slog.Default(), V2: true, RequiredProtocolVersion: required}))
			defer srv.Close()
			for _, origin := range []string{"https://foreign.example", srv.URL, ""} {
				headers := http.Header{}
				if origin != "" {
					headers.Set("Origin", origin)
				}
				conn, resp, err := dialV2Opts(t, t.Context(), srv, "?protocolVersion=2", &websocket.DialOptions{HTTPHeader: headers})
				if required == 2 && origin == "https://foreign.example" {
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
