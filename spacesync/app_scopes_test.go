package spacesync

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/internal/appwire"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/bluesky-social/space-sync/protocol"
	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
)

const scopeA = "com.example.board"
const scopeB = "com.example.notes"

var scopedRefA = syntax.NewSpaceRef("did:web:authority.example", scopeA, "a")
var scopedRefB = syntax.NewSpaceRef("did:web:authority.example", scopeB, "b")

func TestAppScopeValidation(t *testing.T) {
	_, server := appBrokerTestNew(t, nil)
	ctx := appBrokerTestContext(t)
	tooMany := url.Values{}
	for range 101 {
		tooMany.Add("spaceTypes", scopeA)
	}
	for _, query := range []string{"spaceTypes=", "spaceTypes=invalid", "spaceTypes=com.example.*", tooMany.Encode()} {
		_, response, err := websocket.Dial(ctx, server.URL+protocol.Path+"?"+query, &websocket.DialOptions{HTTPClient: server.Client(), HTTPHeader: http.Header{"Authorization": {"Bearer " + appBrokerTestSecret}}, Subprotocols: []string{protocol.Subprotocol}})
		require.Error(t, err)
		require.NotNil(t, response)
		require.Equal(t, http.StatusBadRequest, response.StatusCode)
		_ = response.Body.Close()
	}
	conn, _, err := dialAppScope(ctx, server, []string{scopeA})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.CloseNow() })
}

func dialAppScope(ctx context.Context, server *httptest.Server, types []string) (*websocket.Conn, *http.Response, error) {
	query := url.Values{}
	for _, value := range types {
		query.Add("spaceTypes", value)
	}
	endpoint := server.URL + protocol.Path
	if types != nil {
		endpoint += "?" + query.Encode()
	}
	return websocket.Dial(ctx, endpoint, &websocket.DialOptions{HTTPClient: server.Client(), HTTPHeader: http.Header{"Authorization": {"Bearer " + appBrokerTestSecret}}, Subprotocols: []string{protocol.Subprotocol}})
}

func waitAppPeers(t *testing.T, broker *appBroker, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		broker.mu.Lock()
		defer broker.mu.Unlock()
		count := 0
		for session := range broker.connections {
			if broker.currentLocked(session) {
				count++
			}
		}
		return count == want
	}, time.Second, time.Millisecond)
}

func TestAppScopeAdmission(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second []string
		accepted      bool
	}{
		{"plain then plain", nil, nil, false},
		{"plain then scoped", nil, []string{scopeA}, false},
		{"scoped then plain", []string{scopeA}, nil, false},
		{"same type", []string{scopeA}, []string{scopeA}, false},
		{"normalized authority", []string{scopeA}, []string{"COM.EXAMPLE.board"}, false},
		{"overlapping types", []string{scopeA, scopeB}, []string{scopeB}, false},
		{"disjoint types", []string{scopeA}, []string{scopeB}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker, server := appBrokerTestNew(t, nil)
			ctx := appBrokerTestContext(t)
			first, _, err := dialAppScope(ctx, server, tc.first)
			require.NoError(t, err)
			t.Cleanup(func() { _ = first.CloseNow() })
			second, response, err := dialAppScope(ctx, server, tc.second)
			if tc.accepted {
				require.NoError(t, err)
				t.Cleanup(func() { _ = second.CloseNow() })
				waitAppPeers(t, broker, 2)
			} else {
				require.Error(t, err)
				require.Equal(t, http.StatusConflict, response.StatusCode)
				_ = response.Body.Close()
				waitAppPeers(t, broker, 1)
			}
		})
	}
}

func TestAppScopeConcurrentAdmission(t *testing.T) {
	for range 10 {
		broker, server := appBrokerTestNew(t, nil)
		ctx := appBrokerTestContext(t)
		type result struct {
			conn     *websocket.Conn
			response *http.Response
			err      error
		}
		results := make(chan result, 2)
		start := make(chan struct{})
		for range 2 {
			go func() { <-start; c, r, e := dialAppScope(ctx, server, []string{scopeA}); results <- result{c, r, e} }()
		}
		close(start)
		accepted := 0
		for range 2 {
			got := <-results
			if got.err == nil {
				accepted++
				t.Cleanup(func() { _ = got.conn.CloseNow() })
			} else {
				require.NotNil(t, got.response)
				require.Equal(t, http.StatusConflict, got.response.StatusCode)
				_ = got.response.Body.Close()
			}
		}
		require.Equal(t, 1, accepted)
		waitAppPeers(t, broker, 1)
	}
}

type scopeBackend struct {
	mu      sync.Mutex
	refs    []syntax.SpaceRef
	failure bool
	grant   string
}

func (s *scopeBackend) handle(_ context.Context, method string, _ json.RawMessage, respond func(any) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failure {
		return &protocol.Error{Code: protocol.CodeUnavailable}
	}
	switch method {
	case protocol.MethodListManagedSpaces:
		refs := make([]string, 0, len(s.refs))
		for _, ref := range s.refs {
			refs = append(refs, ref.String())
		}
		slices.Sort(refs)
		return respond(protocol.ListManagedSpacesResult{Spaces: refs, Revision: "snapshot"})
	case protocol.MethodGetAuthorization:
		return respond(map[string]string{"grantId": s.grant})
	default:
		return &protocol.Error{Code: protocol.CodeMethodNotFound}
	}
}
func startScopedApp(t *testing.T, broker *appBroker, server *httptest.Server, types []string, backend *scopeBackend, want int) *appwire.Peer {
	t.Helper()
	conn, _, err := dialAppScope(appBrokerTestContext(t), server, types)
	require.NoError(t, err)
	peer := appwire.NewPeer(t.Context(), conn, backend.handle)
	peer.Start()
	t.Cleanup(func() { peer.Close(); <-peer.Done() })
	waitAppPeers(t, broker, want)
	return peer
}
func requireCatalogue(t *testing.T, ctx context.Context, broker *appBroker, refs ...syntax.SpaceRef) {
	t.Helper()
	cat, err := fetchCatalogue(ctx, broker)
	require.NoError(t, err)
	var got []string
	for ref := range cat.spaces {
		got = append(got, ref.String())
	}
	want := make([]string, 0, len(refs))
	for _, ref := range refs {
		want = append(want, ref.String())
	}
	require.ElementsMatch(t, want, got)
}

func TestScopedCataloguesRoutingAndDisconnect(t *testing.T) {
	broker, server := appBrokerTestNew(t, func(_ context.Context, _ string, _ json.RawMessage, respond func(any) error) error {
		return respond(struct{}{})
	})
	ctx := appBrokerTestContext(t)
	a := &scopeBackend{refs: []syntax.SpaceRef{scopedRefA}, grant: "a"}
	b := &scopeBackend{refs: []syntax.SpaceRef{scopedRefB}, grant: "b"}
	peerA := startScopedApp(t, broker, server, []string{scopeA}, a, 1)
	peerB := startScopedApp(t, broker, server, []string{scopeB}, b, 2)
	requireCatalogue(t, ctx, broker, scopedRefA, scopedRefB)
	b.mu.Lock()
	b.failure = true
	b.mu.Unlock()
	requireCatalogue(t, ctx, broker, scopedRefA, scopedRefB)
	b.mu.Lock()
	b.failure = false
	b.mu.Unlock()
	for _, tc := range []struct {
		ref   syntax.SpaceRef
		grant string
	}{{scopedRefA, "a"}, {scopedRefB, "b"}} {
		var out struct {
			GrantID string `json:"grantId"`
		}
		require.NoError(t, broker.Call(ctx, protocol.MethodGetAuthorization, protocol.GetAuthorizationParams{Space: tc.ref.String()}, &out))
		require.Equal(t, tc.grant, out.GrantID)
	}
	appBrokerTestAssertCode(t, peerA.Call(ctx, protocol.MethodNotifySpaceAvailable, protocol.NotifySpaceAvailableParams{Space: scopedRefB.String()}, new(struct{})), protocol.CodeSpaceNotManaged)
	require.NoError(t, peerA.Call(ctx, protocol.MethodNotifySpaceAvailable, protocol.NotifySpaceAvailableParams{Space: scopedRefA.String()}, new(struct{})))
	a.mu.Lock()
	a.refs = []syntax.SpaceRef{scopedRefB}
	a.mu.Unlock()
	requireCatalogue(t, ctx, broker, scopedRefA, scopedRefB) // Reject out-of-scope traversal without replacing A.
	a.mu.Lock()
	a.refs = nil
	a.mu.Unlock()
	peerB.Close()
	waitAppPeers(t, broker, 1)
	requireCatalogue(t, ctx, broker, scopedRefB) // Empty A cannot withdraw disconnected B.
	appBrokerTestAssertCode(t, broker.Call(ctx, protocol.MethodGetAuthorization, protocol.GetAuthorizationParams{Space: scopedRefB.String()}, new(struct{})), protocol.CodeUnavailable)
	b.mu.Lock()
	b.refs = nil
	b.mu.Unlock()
	startScopedApp(t, broker, server, []string{scopeB}, b, 2)
	requireCatalogue(t, ctx, broker)
}

func TestScopedCatalogueSurvivesRestart(t *testing.T) {
	ctx := appBrokerTestContext(t)
	dir := t.TempDir()
	broker, server := appBrokerTestNew(t, nil)
	_, _, stop := launchWithdrawalRuntime(t, ctx, dir, nil, testSource{start: broker.loadCatalogue, bootstrap: func(context.Context, *archive.Sink) error { return nil }})
	startScopedApp(t, broker, server, []string{scopeA}, &scopeBackend{refs: []syntax.SpaceRef{scopedRefA}}, 1)
	startScopedApp(t, broker, server, []string{scopeB}, &scopeBackend{refs: []syntax.SpaceRef{scopedRefB}}, 2)
	requireCatalogue(t, ctx, broker, scopedRefA, scopedRefB)
	stop()
	restarted, nextServer := appBrokerTestNew(t, nil)
	_, _, stopNext := launchWithdrawalRuntime(t, ctx, dir, nil, testSource{start: restarted.loadCatalogue, bootstrap: func(context.Context, *archive.Sink) error { return nil }})
	requireCatalogue(t, ctx, restarted, scopedRefA, scopedRefB)
	startScopedApp(t, restarted, nextServer, []string{scopeA}, &scopeBackend{}, 1)
	requireCatalogue(t, ctx, restarted, scopedRefB)
	startScopedApp(t, restarted, nextServer, []string{scopeB}, &scopeBackend{}, 2)
	requireCatalogue(t, ctx, restarted)
	stopNext()
	last, _ := appBrokerTestNew(t, nil)
	launchWithdrawalRuntime(t, ctx, dir, nil, testSource{start: last.loadCatalogue, bootstrap: func(context.Context, *archive.Sink) error { return nil }})
	requireCatalogue(t, ctx, last)
}

func TestScopedWithdrawalKeepsOtherWorker(t *testing.T) {
	ctx := appBrokerTestContext(t)
	m, err := New(Options{PublicOrigin: "https://app.example", BrokerSecret: appBrokerTestSecret, PublicJetstreamURL: "https://jetstream.example", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, m.Close()) })
	runtime, sink, _ := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, m.Routes(), testSource{
		start:     func(state *archive.State) error { m.state = state; m.ctx = ctx; return m.broker.loadCatalogue(state) },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	server := &httptest.Server{URL: "http://" + runtime.Addr()}
	a := &scopeBackend{refs: []syntax.SpaceRef{scopedRefA}}
	startScopedApp(t, m.broker, server, []string{scopeA}, a, 1)
	startScopedApp(t, m.broker, server, []string{scopeB}, &scopeBackend{refs: []syntax.SpaceRef{scopedRefB}}, 2)
	_, cat, err := m.refreshCatalogue(ctx)
	require.NoError(t, err)
	require.Len(t, cat.spaces, 2)
	workerA, workerB := m.ensureWorker(scopedRefA), m.ensureWorker(scopedRefB)
	require.NoError(t, m.selectSpace(ctx, sink, scopedRefA, workerA))
	require.NoError(t, m.selectSpace(ctx, sink, scopedRefB, workerB))
	a.mu.Lock()
	a.refs = nil
	a.mu.Unlock()
	old, cat, err := m.refreshCatalogue(ctx)
	require.NoError(t, err)
	require.NoError(t, m.withdrawUnlisted(ctx, sink, old, cat))
	require.ErrorIs(t, workerA.ctx.Err(), context.Canceled)
	require.NoError(t, workerB.ctx.Err())
	require.Same(t, workerB, m.ensureWorker(scopedRefB))
	_, hasA, err := m.state.Get([]byte("source/catalogue/" + encoded(scopedRefA.String())))
	require.NoError(t, err)
	require.False(t, hasA)
	_, hasB, err := m.state.Get([]byte("source/catalogue/" + encoded(scopedRefB.String())))
	require.NoError(t, err)
	require.True(t, hasB)
}

func TestScopedCatalogueNeverContinuesPagesOnSuccessor(t *testing.T) {
	broker, server := appBrokerTestNew(t, nil)
	ctx := appBrokerTestContext(t)
	conn, _, err := dialAppScope(ctx, server, []string{scopeA})
	require.NoError(t, err)
	secondPage := make(chan struct{})
	old := appwire.NewPeer(ctx, conn, func(ctx context.Context, _ string, raw json.RawMessage, respond func(any) error) error {
		var input protocol.ListManagedSpacesParams
		require.NoError(t, json.Unmarshal(raw, &input))
		if input.Cursor == "" {
			cursor := "old-page-2"
			return respond(protocol.ListManagedSpacesResult{Spaces: []string{scopedRefA.String()}, Revision: "old", Cursor: &cursor})
		}
		close(secondPage)
		<-ctx.Done()
		return ctx.Err()
	})
	old.Start()
	t.Cleanup(func() { old.Close(); <-old.Done() })
	waitAppPeers(t, broker, 1)
	finished := make(chan error, 1)
	go func() { _, err := fetchCatalogue(ctx, broker); finished <- err }()
	select {
	case <-secondPage:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	old.Close()
	waitAppPeers(t, broker, 0)
	next := syntax.NewSpaceRef("did:web:authority.example", scopeA, "new")
	startScopedApp(t, broker, server, []string{scopeA}, &scopeBackend{refs: []syntax.SpaceRef{next}}, 1)
	select {
	case err := <-finished:
		require.Error(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	requireCatalogue(t, ctx, broker, next)
}
