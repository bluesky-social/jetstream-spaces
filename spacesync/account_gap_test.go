package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/identitycache"
	jetstream "github.com/bluesky-social/space-sync/jetstream"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/bluesky-social/space-sync/jetstream/segment"
	"github.com/coder/websocket"
)

func awaitAccountCondition(t *testing.T, ctx context.Context, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
}

func accountFixtureRecord(t *testing.T, did string) segment.Event {
	t.Helper()
	payload, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "private": did})
	if err != nil {
		t.Fatal(err)
	}
	return segment.Event{Kind: segment.KindCreate, Space: syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "accounts").String(), DID: did, Collection: "com.example.record", Rkey: "same", Rev: "3l54abcde2222", WitnessedAt: time.Now().UnixMicro(), Payload: payload}
}

func TestExpiredAccountCursorCapturesLiveThenRecoversRetainedAuthors(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deleted := syntax.DID("did:web:deleted.example")
	migrated := syntax.DID("did:web:migrated.example")
	suspended := syntax.DID("did:web:suspended.example")
	unrelated := syntax.DID("did:web:unrelated.example")
	var liveCaptured atomic.Bool
	var expiredRequests, statusRequests, oldHostRequests atomic.Int32
	var failStatus atomic.Bool
	failStatus.Store(true)
	pds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		statusRequests.Add(1)
		if !liveCaptured.Load() {
			t.Error("account status sweep started before fresh live capture")
		}
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepoStatus" {
			t.Errorf("recovery restarted removed-writer synchronization: %s", r.URL)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		did := r.URL.Query().Get("did")
		if did == unrelated.String() {
			t.Error("unrelated author reached account status reconciliation")
		}
		if did == deleted.String() && failStatus.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		status := map[string]any{"did": did, "active": did == migrated.String()}
		if did == deleted.String() {
			status["status"] = "deleted"
		} else if did == suspended.String() {
			status["status"] = "suspended"
		}
		_ = json.NewEncoder(w).Encode(status)
	}))
	defer pds.Close()
	old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		oldHostRequests.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"did": migrated.String(), "active": false, "status": "deleted"})
	}))
	defer old.Close()
	directory := identity.NewMockDirectory()
	insert := func(did syntax.DID, host string) {
		directory.Insert(identity.Identity{DID: did, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: host}}})
	}
	insert(migrated, old.URL)
	cache := identitycache.NewCacheDirectory(directory, 32, time.Hour, time.Minute, time.Minute)
	if _, err := cache.LookupDID(ctx, migrated); err != nil {
		t.Fatal(err)
	}
	for _, did := range []syntax.DID{deleted, migrated, suspended} {
		insert(did, pds.URL)
	}
	public := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/xrpc/network.bsky.jetstream.getZstdDictionary":
			http.NotFound(w, r)
		case "/xrpc/network.bsky.jetstream.subscribeEvents":
			if r.URL.Query().Get("cursor") == "5" {
				expiredRequests.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"CursorTooOld","message":"lookback floor 10"}`))
				return
			}
			if r.URL.Query().Has("cursor") {
				t.Errorf("expired cursor recovery did not start from live tip: %s", r.URL)
			}
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"xrpc.v1.json"}})
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			liveCaptured.Store(true)
			for i, did := range []syntax.DID{migrated, unrelated} {
				account := jetstream.Account{DID: did.String(), Active: did != unrelated, Status: "", Seq: int64(900 + i), Time: "2026-10-08T00:00:00Z"}
				if did == unrelated {
					account.Status = "deleted"
				}
				frame, _ := json.Marshal(map[string]any{"$type": "message", "payload": map[string]any{"$type": "network.bsky.jetstream.subscribeEvents#account", "seq": 20 + i, "did": did.String(), "time": "2026-10-08T00:00:00Z", "account": account}})
				if err := conn.Write(ctx, websocket.MessageText, frame); err != nil {
					return
				}
			}
			_, _, _ = conn.Read(ctx)
		default:
			t.Errorf("recovery requested protected public archive: %s", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer public.Close()
	var diagnostics bytes.Buffer
	m := accountFixtureManager(t, cache, public.URL, t.TempDir(), &diagnostics)
	ref := syntax.SpaceRef(accountFixtureRecord(t, deleted.String()).Space)
	var runtime *archive.Runtime
	_, sink, stop := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start: func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(ctx context.Context, sink *archive.Sink) error {
			for _, did := range []syntax.DID{deleted, migrated, suspended} {
				row := accountFixtureRecord(t, did.String())
				if _, err := sink.Apply(ctx, events(row), []archive.Mutation{{Key: []byte(repoPrefix(ref, did) + "head"), Value: []byte("retained")}}); err != nil {
					return err
				}
			}
			// Removing a writer must not remove its historical deletion eligibility.
			payload, err := segment.MarshalScope(segment.ScopeData{Operation: "repoRemoved", Cause: "authorityInventoryWithdrawn", LastKnownRev: "3l54abcde2222"})
			if err != nil {
				return err
			}
			_, err = sink.Apply(ctx, events(segment.Event{Kind: segment.KindScope, Space: ref.String(), DID: deleted.String(), WitnessedAt: time.Now().UnixMicro(), Payload: payload}), []archive.Mutation{{Key: []byte(repoPrefix(ref, deleted) + "head"), Delete: true}})
			return err
		},
	})
	accepted := jetstream.Account{DID: migrated.String(), Active: false, Status: "deactivated", Seq: 501, Time: "2026-10-07T00:00:00Z"}
	queueAccountReceipt(t, m, accountReceipt{Cursor: 4, TimeUS: time.Now().UnixMicro(), Account: accepted})
	if err := m.state.Journal([]archive.Mutation{{Key: []byte(accountReceivedKey), Value: []byte("5")}}); err != nil {
		t.Fatal(err)
	}
	if err := m.loadAccountCursors(); err != nil {
		t.Fatal(err)
	}
	stage, err := archive.StagingAuthorDirectory(m.opts.DataDir, ref.String(), deleted.String())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(stage, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage, "private.car"), []byte("private staging"), 0600); err != nil {
		t.Fatal(err)
	}
	accountsDone := make(chan struct{})
	go func() { defer close(accountsDone); m.consumeAccounts(ctx) }()
	defer func() { cancel(); <-accountsDone }()
	awaitAccountCondition(t, ctx, func() bool { m.mu.Lock(); defer m.mu.Unlock(); return m.accountReceived == 21 })
	pending, err := m.state.Scan([]byte("source/account/receipt/"))
	if err != nil || len(pending) != 2 {
		t.Fatalf("gap lost accepted receipt or journaled unrelated deletion: receipts=%d err=%v", len(pending), err)
	}
	if err := m.drainAccounts(ctx, sink); err == nil || !retryableSourceFailure(err) {
		t.Fatalf("unavailable current PDS did not retain pending sweep: %v", err)
	}
	if found, err := m.state.HasAuthor(deleted.String()); err != nil || !found {
		t.Fatalf("network error purged retained removed-writer history: found=%t err=%v", found, err)
	}
	if _, found, err := m.state.Get([]byte(accountRecoveryKey)); err != nil || !found {
		t.Fatalf("failed sweep lost durable progress: found=%t err=%v", found, err)
	}
	assertAccountCursor(t, m, accountLiveKey, 21)
	failStatus.Store(false)
	if err := m.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	if _, found, err := m.state.Get([]byte(accountRecoveryKey)); err != nil || found {
		t.Fatalf("successful sweep left recovery pending: found=%t err=%v", found, err)
	}
	if _, err := os.Stat(stage); !os.IsNotExist(err) {
		t.Fatalf("account recovery retained private author staging: %v", err)
	}
	for _, did := range []syntax.DID{migrated, suspended} {
		if found, err := m.state.HasAuthor(did.String()); err != nil || !found {
			t.Fatalf("account recovery crossed author isolation for %s: %v %v", did, found, err)
		}
	}
	if _, found, err := m.state.Get([]byte("source/deletedAccount/" + encoded(unrelated.String()))); err != nil || found {
		t.Fatalf("unrelated public deletion caused global purge: found=%t err=%v", found, err)
	}
	m.mu.Lock()
	gapAt := m.replayGapAt
	m.mu.Unlock()
	if _, err := time.Parse(time.RFC3339Nano, gapAt); err != nil || !strings.Contains(diagnostics.String(), "replayGapAt="+gapAt) {
		t.Fatalf("replay gap missing datetime diagnostic: %q %v", diagnostics.String(), err)
	}
	if expiredRequests.Load() != 1 || oldHostRequests.Load() != 0 || statusRequests.Load() < 4 {
		t.Fatalf("recovery cursor/identity behavior: expired=%d oldHost=%d status=%d", expiredRequests.Load(), oldHostRequests.Load(), statusRequests.Load())
	}
	cancel()
	<-accountsDone
	stop()
	// Restart rebuilds neither lost relay events nor the completed sweep.
	restarted := accountFixtureManager(t, cache, public.URL, m.opts.DataDir)
	runtime, _, _ = launchWithdrawalRuntime(t, context.Background(), m.opts.DataDir, nil, testSource{start: func(state *archive.State) error { restarted.state = state; return restarted.loadAccountCursors() }, bootstrap: func(context.Context, *archive.Sink) error { return nil }})
	if restarted.replayGapAt != gapAt || restarted.accountReplayCursor != 21 || restarted.accountRecovery.GapAt != "" {
		t.Fatalf("restart lost independent replay cursor/gap/sweep coordinates: %+v", restarted.accountRecovery)
	}
	replayCtx, replayCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer replayCancel()
	rows := replayAccountFixture(t, replayCtx, runtime)
	retainedRecords, acceptedReceipts, observedDeletion := 0, 0, 0
	for _, row := range rows {
		if row.Kind == jetstream.KindCommit {
			if row.DID == deleted.String() || row.DID == unrelated.String() {
				t.Fatalf("recovery served deleted or unrelated records: %+v", row)
			}
			retainedRecords++
		}
		if row.Account != nil {
			if *row.Account == accepted {
				acceptedReceipts++
			}
			if row.DID == deleted.String() {
				if row.Account.Status != "deleted" || row.Account.Seq != 0 || row.Account.Time != "" {
					t.Fatalf("gap recovery invented lost upstream history: %+v", row)
				}
				observedDeletion++
			}
		}
	}
	if retainedRecords != 2 || acceptedReceipts != 1 || observedDeletion != 1 {
		t.Fatalf("consumer recovery output: records=%s receipts=%d deletion=%d rows=%s", strconv.Itoa(retainedRecords), acceptedReceipts, observedDeletion, fmt.Sprint(rows))
	}
}
