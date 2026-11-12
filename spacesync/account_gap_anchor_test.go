package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/space-sync/jetstream"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/coder/websocket"
)

func TestFreshAccountDisconnectReconcilesRetainedAuthorBeforeFirstLiveEvent(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	did := syntax.DID("did:web:fresh-disconnect.example")
	pds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepoStatus" || r.URL.Query().Get("did") != did.String() {
			t.Errorf("unexpected account reconciliation: %s", r.URL)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": false, "status": "deactivated"})
	}))
	defer pds.Close()
	directory := identity.NewMockDirectory()
	directory.Insert(identity.Identity{DID: did, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: pds.URL}}})
	var connections atomic.Int32
	public := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/xrpc/network.bsky.jetstream.getZstdDictionary":
			http.NotFound(w, r)
		case "/xrpc/network.bsky.jetstream.subscribeEvents":
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"xrpc.v1.json"}})
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			if connections.Add(1) == 1 {
				_ = conn.Close(websocket.StatusGoingAway, "disconnect before the first account event")
				return
			}
			if r.URL.Query().Has("cursor") {
				t.Errorf("fresh recovery invented a public resume coordinate: %s", r.URL)
			}
			_, _, _ = conn.Read(ctx)
		default:
			t.Errorf("fresh recovery requested public archive data: %s", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer public.Close()
	m := accountFixtureManager(t, directory, public.URL, t.TempDir())
	runtime, sink, _ := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start: func(state *archive.State) error { m.state = state; return m.loadAccountCursors() },
		bootstrap: func(ctx context.Context, sink *archive.Sink) error {
			_, err := sink.Apply(ctx, events(accountFixtureRecord(t, did.String())), nil)
			return err
		},
	})
	done := make(chan struct{})
	go func() { defer close(done); m.consumeAccounts(ctx) }()
	defer func() { cancel(); <-done }()
	awaitAccountCondition(t, ctx, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.accountRecovery.GapAt != "" && m.accountClient != nil && m.accountClient.Stats().LiveConnected
	})
	if err := m.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	client, err := jetstream.Subscribe("http://"+runtime.Addr(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithBatchSize(1))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	seenInactive := false
	for batch, err := range client.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range batch.Events() {
			if event.Kind == jetstream.KindCommit {
				t.Fatal("fresh disconnect exposed retained private records after status reconciliation")
			}
			if event.Account != nil {
				if event.DID != did.String() || event.Account.Active || event.Account.Status != "deactivated" {
					t.Fatalf("unexpected reconciled account: %+v", event)
				}
				seenInactive = true
			}
		}
		if seenInactive {
			break
		}
	}
	if !seenInactive {
		t.Fatal("fresh disconnect did not publish reconciled inactivity")
	}
	assertAccountCursor(t, m, accountLiveKey, 0)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.replayGapAt == "" {
		t.Fatal("quiet unanchored recovery claimed complete public coverage")
	}
}

func TestAccountRecoveryWithoutLiveEventCannotReuseExpiredCursor(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	did := syntax.DID("did:web:quiet.example")
	var statusCalls atomic.Int32
	pds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		statusCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": true})
	}))
	defer pds.Close()
	directory := identity.NewMockDirectory()
	directory.Insert(identity.Identity{DID: did, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: pds.URL}}})
	public := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/xrpc/network.bsky.jetstream.getZstdDictionary":
			http.NotFound(w, r)
		case "/xrpc/network.bsky.jetstream.subscribeEvents":
			if r.URL.Query().Get("cursor") == "5" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"CursorTooOld","message":"lookback floor 10"}`))
				return
			}
			if r.URL.Query().Has("cursor") {
				t.Errorf("quiet recovery used an invented resume coordinate: %s", r.URL)
			}
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"xrpc.v1.json"}})
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			_, _, _ = conn.Read(ctx)
		default:
			t.Errorf("quiet recovery requested public archive: %s", r.URL)
		}
	}))
	defer public.Close()
	m := accountFixtureManager(t, directory, public.URL, t.TempDir())
	_, sink, stop := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start: func(state *archive.State) error {
			m.state = state
			if err := state.Journal([]archive.Mutation{{Key: []byte(accountReceivedKey), Value: []byte("5")}}); err != nil {
				return err
			}
			return m.loadAccountCursors()
		},
		bootstrap: func(ctx context.Context, sink *archive.Sink) error {
			_, err := sink.Apply(ctx, events(accountFixtureRecord(t, did.String())), nil)
			return err
		},
	})
	done := make(chan struct{})
	go func() { defer close(done); m.consumeAccounts(ctx) }()
	defer func() { cancel(); <-done }()
	awaitAccountCondition(t, ctx, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.accountRecovery.GapAt != "" && m.accountClient != nil && m.accountClient.Stats().LiveConnected
	})
	if err := m.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	if statusCalls.Load() != 1 {
		t.Fatalf("quiet capture did not reconcile retained data: requests=%d", statusCalls.Load())
	}
	assertAccountCursor(t, m, accountLiveKey, 0)
	cancel()
	<-done
	stop()
	// Restoring source state with no first live event must require a new
	// present-status sweep, not claim a resumable checkpoint at old cursor 5.
	restarted := accountFixtureManager(t, directory, public.URL, m.opts.DataDir)
	_, _, _ = launchWithdrawalRuntime(t, context.Background(), m.opts.DataDir, nil, testSource{
		start:     func(state *archive.State) error { restarted.state = state; return restarted.loadAccountCursors() },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	if restarted.accountReplayCursor != 0 || restarted.accountRecovery.GapAt == "" || restarted.accountRecovery.After != "" {
		t.Fatalf("restart silently reused expired/unanchored coverage: cursor=%d recovery=%+v", restarted.accountReplayCursor, restarted.accountRecovery)
	}
}

func TestAccountRecoveryUnanchoredPartialSweepRestartsAfterDowntimeDeletion(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	authors := []syntax.DID{"did:web:first.example", "did:web:second.example"}
	sort.Slice(authors, func(i, j int) bool { return encoded(authors[i].String()) < encoded(authors[j].String()) })
	visited, remaining := authors[0], authors[1]
	acceptedDeleted := syntax.DID("did:web:accepted-deleted.example")
	var restarted, captured atomic.Bool
	var visitedChecks atomic.Int32
	pds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepoStatus" || !captured.Load() {
			t.Errorf("recovery checked status without fresh tip capture: %s", r.URL)
		}
		did := r.URL.Query().Get("did")
		if did == acceptedDeleted.String() {
			t.Error("restart re-confirmed an already accepted deletion intent")
		}
		if did == remaining.String() && !restarted.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		status := map[string]any{"did": did, "active": true}
		if did == visited.String() {
			visitedChecks.Add(1)
			if restarted.Load() {
				status["active"], status["status"] = false, "deleted"
			}
		}
		_ = json.NewEncoder(w).Encode(status)
	}))
	defer pds.Close()
	directory := identity.NewMockDirectory()
	for _, did := range authors {
		directory.Insert(identity.Identity{DID: did, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: pds.URL}}})
	}
	public := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/xrpc/network.bsky.jetstream.getZstdDictionary":
			http.NotFound(w, r)
		case "/xrpc/network.bsky.jetstream.subscribeEvents":
			if r.URL.Query().Get("cursor") == "5" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"CursorTooOld","message":"lookback floor 10"}`))
				return
			}
			if r.URL.Query().Has("cursor") {
				t.Errorf("unanchored restart invented a replay coordinate: %s", r.URL)
			}
			// Model the live anchor before the upgrade: the client can start
			// reconciliation as soon as it receives the 101 response, before
			// websocket.Accept returns on this goroutine.
			captured.Store(true)
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"xrpc.v1.json"}})
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			// Neither connection supplies a first account event. The second
			// starts after the visited author's downtime deletion.
			_, _, _ = conn.Read(ctx)
		default:
			t.Errorf("account recovery requested private source data: %s", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer public.Close()
	m := accountFixtureManager(t, directory, public.URL, t.TempDir())
	retained := accountFixtureRecord(t, remaining.String())
	_, sink, stop := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start: func(state *archive.State) error {
			m.state = state
			if err := state.Journal([]archive.Mutation{{Key: []byte(accountReceivedKey), Value: []byte("5")}}); err != nil {
				return err
			}
			return m.loadAccountCursors()
		},
		bootstrap: func(ctx context.Context, sink *archive.Sink) error {
			// No current source head or selected space can trigger a private
			// refresh; retained bytes depend on the account sweep for deletion.
			_, err := sink.Apply(ctx, events(accountFixtureRecord(t, visited.String()), retained), nil)
			return err
		},
	})
	captureCtx, stopCapture := context.WithCancel(ctx)
	captureDone := make(chan struct{})
	go func() { defer close(captureDone); m.consumeAccounts(captureCtx) }()
	defer func() { stopCapture(); <-captureDone }()
	awaitAccountCondition(t, ctx, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.accountRecovery.GapAt != "" && m.accountClient != nil && m.accountClient.Stats().LiveConnected
	})
	if err := m.drainAccounts(ctx, sink); err == nil || !retryableSourceFailure(err) {
		t.Fatalf("second author's unavailable PDS did not leave a partial sweep: %v", err)
	}
	value, found, err := m.state.Get([]byte(accountRecoveryKey))
	var partial accountRecoveryState
	if err != nil || !found || json.Unmarshal(value, &partial) != nil || partial.After != encoded(visited.String()) {
		t.Fatalf("fixture did not save visited author progress: recovery=%s found=%t err=%v", value, found, err)
	}
	assertAccountCursor(t, m, accountLiveKey, 0)
	stopCapture()
	<-captureDone
	// These accepted receipts and the confirmed decision must survive the
	// coverage reset. They are not replayable from the quiet live connection.
	deletion := jetstream.Account{DID: acceptedDeleted.String(), Active: false, Status: "deleted", Seq: 701, Time: "2026-10-08T00:00:00Z"}
	accepted := jetstream.Account{DID: remaining.String(), Active: true, Seq: 702, Time: "2026-10-08T00:00:01Z"}
	deletionReceipt := queueAccountReceipt(t, m, accountReceipt{Cursor: 6, TimeUS: time.Now().UnixMicro(), Account: deletion})
	acceptedReceipt := queueAccountReceipt(t, m, accountReceipt{Cursor: 7, TimeUS: time.Now().UnixMicro(), Account: accepted})
	intent := []byte("source/deletedAccount/" + encoded(acceptedDeleted.String()))
	if err := m.state.Journal([]archive.Mutation{{Key: intent, Value: []byte("1")}}); err != nil {
		t.Fatal(err)
	}
	stop()
	captured.Store(false)
	restarted.Store(true)
	next := accountFixtureManager(t, directory, public.URL, m.opts.DataDir)
	runtime, sink, _ := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start:     func(state *archive.State) error { return next.Start(ctx, state) },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
		close:     next.Close,
	})
	if err := next.waitAccountReady(ctx); err != nil {
		t.Fatal(err)
	}
	for _, key := range [][]byte{deletionReceipt, acceptedReceipt, intent} {
		if _, found, err := next.state.Get(key); err != nil || !found {
			t.Fatalf("unanchored restart discarded accepted work %s: found=%t err=%v", key, found, err)
		}
	}
	if err := next.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	rows := replayAccountFixture(t, ctx, runtime)
	retainedRecords, preservedReceipt, preservedDeletion := 0, 0, 0
	var accounts []jetstream.Account
	for _, row := range rows {
		if row.Commit != nil {
			if row.DID == visited.String() {
				t.Fatalf("unanchored partial sweep served author deleted during downtime: %+v", row)
			}
			if row.DID != remaining.String() || !bytes.Equal(row.Commit.RecordCBOR, retained.Payload) {
				t.Fatalf("recovery changed unrelated private records: %+v", row)
			}
			retainedRecords++
		}
		if row.Account != nil {
			accounts = append(accounts, *row.Account)
		}
		if row.Account != nil && *row.Account == accepted {
			preservedReceipt++
		}
		if row.Account != nil && *row.Account == deletion {
			preservedDeletion++
		}
	}
	if retainedRecords != 1 || preservedReceipt != 1 || preservedDeletion != 1 || visitedChecks.Load() != 2 {
		t.Fatalf("restart coverage/accepted work: records=%d receipt=%d deletion=%d visitedChecks=%d accounts=%+v", retainedRecords, preservedReceipt, preservedDeletion, visitedChecks.Load(), accounts)
	}
	if _, err := sink.Apply(ctx, events(accountFixtureRecord(t, acceptedDeleted.String())), nil); !errors.Is(err, archive.ErrDeletedScope) {
		t.Fatalf("coverage reset lost previously accepted deletion fence: %v", err)
	}
}
