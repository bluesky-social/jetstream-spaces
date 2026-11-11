package appclient

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/internal/appwire"
	"github.com/bluesky-social/space-sync/protocol"
	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
)

func TestSpaceTypesConfigAndGuards(t *testing.T) {
	for _, types := range [][]string{{}, {""}, {"com.example.*"}, {"invalid"}, make([]string, 101)} {
		_, err := New(Config{SyncURL: "http://localhost", BrokerSecret: "secret", Backend: &memoryBackend{}, SpaceTypes: types})
		require.Error(t, err)
	}
	types := []string{"com.example.board"}
	s, err := New(Config{SyncURL: "http://localhost", BrokerSecret: "secret", Backend: &memoryBackend{authorize: func(context.Context, AuthorizationRequest, func(Authorization) error) error {
		t.Fatal("out-of-scope authorization reached backend")
		return nil
	}}, SpaceTypes: types})
	require.NoError(t, err)
	types[0] = "com.example.notes"
	other := syntax.NewSpaceRef("did:web:authority.example", "com.example.notes", "self")
	_, err = invoke(s, protocol.MethodGetAuthorization, `{"space":"`+other.String()+`"}`)
	assertCode(t, err, protocol.CodeSpaceNotManaged)
	assertCode(t, s.NotifySpaceAvailable(t.Context(), other), protocol.CodeSpaceNotManaged)
}

func TestScopedControlReconnectsWithSameQuery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	peers := make(chan *appwire.Peer, 2)
	queries := make(chan []string, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.Path || r.Header.Get("Authorization") != "Bearer secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		queries <- r.URL.Query()["spaceTypes"]
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol.Subprotocol}})
		if err != nil {
			return
		}
		peer := appwire.NewPeer(ctx, conn, nil)
		peer.Start()
		peers <- peer
		<-peer.Done()
	}))
	defer srv.Close()
	s, err := New(Config{SyncURL: srv.URL, BrokerSecret: "secret", SpaceTypes: []string{"com.example.notes", "com.example.board"}, Backend: &memoryBackend{spaces: []syntax.SpaceRef{refA}}})
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	defer func() { cancel(); require.ErrorIs(t, <-done, context.Canceled) }()
	for range 2 {
		var peer *appwire.Peer
		select {
		case peer = <-peers:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		require.Equal(t, []string{"com.example.board", "com.example.notes"}, <-queries)
		var out protocol.ListManagedSpacesResult
		require.NoError(t, peer.Call(ctx, protocol.MethodListManagedSpaces, protocol.ListManagedSpacesParams{}, &out))
		require.Equal(t, []string{refA.String()}, out.Spaces)
		var auth json.RawMessage
		err := peer.Call(ctx, protocol.MethodGetAuthorization, protocol.GetAuthorizationParams{Space: refA.String()}, &auth)
		var failure *protocol.Error
		require.True(t, errors.As(err, &failure))
		require.Equal(t, protocol.CodeNoEligibleGrant, failure.Code)
		peer.Close()
		<-peer.Done()
	}
}
