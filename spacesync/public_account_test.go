package spacesync

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream"
	"github.com/bluesky-social/jetstream/archive"
	"github.com/coder/websocket"
)

func TestPublicAccountsUseUnauthenticatedLiveResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const did = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
	var archiveRequests atomic.Int64
	public := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/xrpc/network.bsky.jetstream.getCapabilities":
			http.NotFound(w, r)
		case "/xrpc/network.bsky.jetstream.getZstdDictionary":
			http.NotFound(w, r)
		case "/xrpc/network.bsky.jetstream.subscribeEvents":
			if r.URL.Query().Get("cursor") != "5" || r.URL.Query().Get("kinds") != "account" || r.URL.Query().Has("protocolVersion") || r.Header.Get("Authorization") != "" {
				t.Errorf("incorrect public live resume: %s", r.URL)
			}
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"xrpc.v1.json"}})
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			frame := []byte(`{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#account","seq":7,"did":"` + did + `","time":"2026-10-08T12:00:00Z","account":{"seq":701,"did":"` + did + `","time":"2026-10-08T11:59:59Z","active":true}}}`)
			if err := conn.Write(r.Context(), websocket.MessageText, frame); err != nil {
				return
			}
			_, _, _ = conn.Read(r.Context())
		default:
			archiveRequests.Add(1)
			http.Error(w, "archive API key required", http.StatusUnauthorized)
		}
	}))
	defer public.Close()
	m := &Manager{opts: Options{PublicOrigin: "https://app.example", PublicJetstreamURL: public.URL, AllowLoopback: true}, wake: make(chan struct{}, 1)}
	runtime, err := archive.New(archive.Config{DataDir: t.TempDir(), Addr: "127.0.0.1:0", LogOutput: io.Discard, Upstream: testSource{
		start: func(state *archive.State) error {
			m.state = state
			m.accountReceived = 5
			m.accountReplayCursor = 5
			return state.Journal([]archive.Mutation{{Key: []byte(accountReceivedKey), Value: []byte("5")}})
		},
		bootstrap: func(ctx context.Context, sink *archive.Sink) error {
			_, err := sink.Apply(ctx, events(accountFixtureRecord(t, did)), nil)
			return err
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- runtime.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		if err := runtime.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	accountsDone := make(chan struct{})
	go func() { defer close(accountsDone); m.consumeAccounts(ctx) }()
	defer func() { cancel(); <-accountsDone }()
	if err := m.waitAccountReady(ctx); err != nil {
		t.Fatalf("public live source did not become ready: %v", err)
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		m.mu.Lock()
		received := m.accountReceived
		m.mu.Unlock()
		if received == 7 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	rows, err := m.state.Scan([]byte("source/account/receipt/"))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("durable account receipts=%d, want 1", len(rows))
	}
	var receipt accountReceipt
	if err := json.Unmarshal(rows[0].Value, &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.Cursor != 7 || receipt.Account.DID != did || receipt.Account.Seq != 701 || !receipt.Account.Active || receipt.Account.Time != "2026-10-08T11:59:59Z" {
		t.Fatalf("public account payload changed: %+v", receipt)
	}
	if archiveRequests.Load() != 0 {
		t.Fatalf("public live feed attempted %d protected archive requests", archiveRequests.Load())
	}
}

func TestPublicAccountAppliedCursorIncludesDiscardedDeletedUpdates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	did := syntax.DID("did:web:deleted.example")
	frames := make(chan []byte)
	public := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/xrpc/network.bsky.jetstream.getCapabilities", "/xrpc/network.bsky.jetstream.getZstdDictionary":
			http.NotFound(w, r)
		case "/xrpc/network.bsky.jetstream.subscribeEvents":
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"xrpc.v1.json"}})
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			for {
				select {
				case frame := <-frames:
					if err := conn.Write(ctx, websocket.MessageText, frame); err != nil {
						return
					}
				case <-ctx.Done():
					return
				}
			}
		default:
			t.Errorf("unexpected public account request: %s", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer public.Close()
	m := accountFixtureManager(t, identity.NewMockDirectory(), public.URL, t.TempDir())
	runtime, sink, _ := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start: func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(ctx context.Context, sink *archive.Sink) error {
			_, err := sink.Apply(ctx, events(accountFixtureRecord(t, did.String())), nil)
			return err
		},
	})
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); m.consumeAccounts(ctx) }()
	defer func() { cancel(); <-done }()
	if err := m.waitAccountReady(ctx); err != nil {
		t.Fatal(err)
	}
	publish := func(cursor uint64, account jetstream.Account) {
		t.Helper()
		frame, err := json.Marshal(map[string]any{"$type": "message", "payload": map[string]any{"$type": "network.bsky.jetstream.subscribeEvents#account", "seq": cursor, "did": account.DID, "time": "2026-10-08T00:00:00Z", "account": account}})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case frames <- frame:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			m.mu.Lock()
			received := m.accountReceived
			m.mu.Unlock()
			if received == cursor {
				return
			}
			select {
			case <-ticker.C:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	account := jetstream.Account{DID: did.String(), Active: false, Status: "deleted", Seq: 701, Time: "2026-10-08T00:00:00Z"}
	publish(7, account)
	if err := m.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	assertAccountCursor(t, m, accountAppliedKey, 7)
	ignored := jetstream.Account{DID: did.String(), Active: true, Seq: 702, Time: "2026-10-08T00:00:01Z"}
	publish(8, ignored)
	canceled, stop := context.WithCancel(ctx)
	stop()
	if err := m.drainAccounts(canceled, sink); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled coverage promotion returned %v", err)
	}
	assertAccountCursor(t, m, accountAppliedKey, 7)
	if err := m.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	assertAccountCursor(t, m, accountReceivedKey, 8)
	assertAccountCursor(t, m, accountAppliedKey, 8)
	if _, found, err := m.state.Get([]byte("source/account/status/" + encoded(did.String()))); err != nil || found {
		t.Fatalf("ignored update resurrected account status: found=%t err=%v", found, err)
	}
	rows := replayAccountFixture(t, ctx, runtime)
	if len(rows) != 1 || rows[0].Account == nil || *rows[0].Account != account {
		t.Fatalf("ignored update changed consumer lifecycle history: %+v", rows)
	}
}
