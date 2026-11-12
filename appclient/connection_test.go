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
)

func TestWebSocketCatalogueAuthorizationAndDurableHint(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connected := make(chan *appwire.Peer, 1)
	accepted := make(chan string, 1)
	handler := func(_ context.Context, method string, raw json.RawMessage, respond func(any) error) error {
		if method != "notifySpaceAvailable" {
			return &protocol.Error{Code: "MethodNotFound"}
		}
		var input struct {
			Space string `json:"space"`
		}
		if err := json.Unmarshal(raw, &input); err != nil {
			return err
		}
		// This channel stands for completed durable acceptance, before the reply.
		accepted <- input.Space
		return respond(struct{}{})
	}
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.Path || r.Header.Get("Authorization") != "Bearer test-secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol.Subprotocol}})
		if err != nil {
			t.Errorf("accept WebSocket: %v", err)
			return
		}
		peer := appwire.NewPeer(ctx, conn, handler)
		peer.Start()
		connected <- peer
		<-peer.Done()
	}))
	defer local.Close()
	s, err := New(Config{SyncURL: local.URL, BrokerSecret: "test-secret", Backend: &memoryBackend{spaces: []syntax.SpaceRef{refA}}})
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- s.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-stopped; !errors.Is(err, context.Canceled) {
			t.Errorf("Run returned %v", err)
		}
	}()
	var peer *appwire.Peer
	select {
	case peer = <-connected:
		defer peer.Close()
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var result cataloguePage
	if err := peer.Call(ctx, protocol.MethodListManagedSpaces, struct{}{}, &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Spaces) != 1 || result.Spaces[0] != refA.String() {
		t.Fatal("wrong WS catalogue")
	}
	var auth struct{}
	err = peer.Call(ctx, protocol.MethodGetAuthorization, struct {
		Space string `json:"space"`
	}{refA.String()}, &auth)
	assertCode(t, err, "NoEligibleGrant")
	// The connection callback can race the peer's connection notification.
	for {
		err = s.NotifySpaceAvailable(ctx, refA)
		if err == nil {
			break
		}
		var failure *protocol.Error
		if !errors.As(err, &failure) || failure.Code != "Unavailable" {
			t.Fatal(err)
		}
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	select {
	case ref := <-accepted:
		if ref != refA.String() {
			t.Fatal("wrong hint")
		}
	default:
		t.Fatal("hint replied before acceptance")
	}
}

func TestCatalogueSnapshotsDoNotSurviveReconnectOrShutdown(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	connected := make(chan *appwire.Peer, 2)
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.Path || r.Header.Get("Authorization") != "Bearer test-secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol.Subprotocol}})
		if err != nil {
			return
		}
		peer := appwire.NewPeer(ctx, conn, nil)
		peer.Start()
		connected <- peer
		<-peer.Done()
	}))
	defer local.Close()
	backend := &memoryBackend{spaces: []syntax.SpaceRef{refA, refB}}
	s, err := New(Config{SyncURL: local.URL, BrokerSecret: "test-secret", Backend: backend})
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- s.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-stopped; !errors.Is(err, context.Canceled) {
			t.Errorf("Run returned %v", err)
		}
		s.catalogue.mu.Lock()
		defer s.catalogue.mu.Unlock()
		if s.catalogue.snapshot != nil || s.catalogue.timer != nil {
			t.Error("shutdown retained a catalogue snapshot")
		}
	}()
	nextPeer := func() *appwire.Peer {
		t.Helper()
		select {
		case peer := <-connected:
			return peer
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return nil
		}
	}
	firstPeer := nextPeer()
	var first cataloguePage
	if err := firstPeer.Call(ctx, protocol.MethodListManagedSpaces, protocol.ListManagedSpacesParams{Limit: 1}, &first); err != nil {
		t.Fatal(err)
	}
	if first.Cursor == "" {
		t.Fatal("first connection did not create a snapshot")
	}
	firstPeer.Close()
	secondPeer := nextPeer()
	defer secondPeer.Close()
	s.catalogue.mu.Lock()
	retained := s.catalogue.snapshot != nil || s.catalogue.timer != nil
	s.catalogue.mu.Unlock()
	if retained {
		t.Fatal("reconnect retained the previous connection's snapshot")
	}
	oldParams := protocol.ListManagedSpacesParams{Limit: 1, Cursor: first.Cursor}
	err = secondPeer.Call(ctx, protocol.MethodListManagedSpaces, oldParams, new(cataloguePage))
	assertCode(t, err, "InvalidRequest")
	var fresh cataloguePage
	if err := secondPeer.Call(ctx, protocol.MethodListManagedSpaces, protocol.ListManagedSpacesParams{Limit: 1}, &fresh); err != nil {
		t.Fatal(err)
	}
	if fresh.Revision != first.Revision || fresh.Cursor == first.Cursor || backend.listCalls.Load() != 2 {
		t.Fatal("reconnect did not start an independent snapshot")
	}
	// Equal membership must not make the previous connection's cursor valid.
	err = secondPeer.Call(ctx, protocol.MethodListManagedSpaces, oldParams, new(cataloguePage))
	assertCode(t, err, "InvalidRequest")
}
