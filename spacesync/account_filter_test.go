package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream"
	"github.com/bluesky-social/jetstream/archive"
	"github.com/coder/websocket"
)

func TestUnrelatedAccountDeletionNeverJournalsOrPurges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const unrelated = "did:web:unrelated.example"
	tracked := syntax.DID("did:web:tracked.example")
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
			frame := []byte(`{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#account","seq":8,"did":"` + unrelated + `","time":"2026-10-08T00:00:00Z","account":{"seq":77,"did":"` + unrelated + `","time":"2026-10-08T00:00:00Z","active":false,"status":"deleted"}}}`)
			if err := conn.Write(ctx, websocket.MessageText, frame); err != nil {
				return
			}
			_, _, _ = conn.Read(ctx)
		default:
			t.Errorf("unrelated deletion triggered upstream request: %s", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer public.Close()
	m := accountFixtureManager(t, identity.NewMockDirectory(), public.URL, t.TempDir())
	runtime, sink, _ := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start: func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(ctx context.Context, sink *archive.Sink) error {
			_, err := sink.Apply(ctx, events(accountFixtureRecord(t, tracked.String())), nil)
			return err
		},
	})
	done := make(chan struct{})
	go func() { defer close(done); m.consumeAccounts(ctx) }()
	defer func() { cancel(); <-done }()
	awaitAccountCondition(t, ctx, func() bool { m.mu.Lock(); defer m.mu.Unlock(); return m.accountReceived == 8 })
	if err := m.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	for _, prefix := range []string{"source/account/receipt/", "source/account/status/", "source/deletedAccount/"} {
		rows, err := m.state.Scan([]byte(prefix))
		if err != nil || len(rows) != 0 {
			data, _ := json.Marshal(rows)
			t.Fatalf("unrelated public deletion entered lifecycle storage under %s: %s %v", prefix, data, err)
		}
	}
	if found, err := m.state.HasAuthor(tracked.String()); err != nil || !found {
		t.Fatalf("unrelated deletion changed tracked author: found=%t err=%v", found, err)
	}
	assertAccountCursor(t, m, accountAppliedKey, 8)
	assertWithdrawalServing(t, ctx, runtime, http.StatusOK)
	rows := replayAccountFixture(t, ctx, runtime)
	if len(rows) != 1 || rows[0].Commit == nil || rows[0].DID != tracked.String() {
		t.Fatalf("unrelated account deletion changed consumer-visible records: %+v", rows)
	}
}

func TestAccountDeletionBeforeFirstMaterializationFencesPrivateSnapshot(t *testing.T) {
	for _, phase := range []string{"authenticated-write-before-staging", "authenticated-write-in-flight", "inventory-first-snapshot-in-flight"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "first-snapshot")
			did := syntax.DID("did:web:first-writer.example")
			other := syntax.DID("did:web:retained-writer.example")
			const unrelated = "did:web:no-interest.example"
			const service = "did:web:app.example#space-sync"
			signer, err := atcrypto.GeneratePrivateKeyP256()
			if err != nil {
				t.Fatal(err)
			}
			private, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "private": "never publish deleted first snapshot"})
			if err != nil {
				t.Fatal(err)
			}
			car, rev := snapshotFixture(t, ref, did, signer, []fixtureRecord{{"com.example.record", "same", private}})
			snapshotStarted, releaseSnapshot := make(chan struct{}), make(chan struct{})
			var release sync.Once
			finishSnapshot := func() { release.Do(func() { close(releaseSnapshot) }) }
			defer finishSnapshot()
			var deleted atomic.Bool
			var confirmations, snapshotRequests atomic.Int32
			writer := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/xrpc/com.atproto.space.getRepo":
					snapshotRequests.Add(1)
					if deleted.Load() {
						t.Error("deleted account admitted a new first-snapshot request")
						w.WriteHeader(http.StatusGone)
						return
					}
					// The active account supplies the complete authentic STAR. Hold
					// only its clean EOF so account deletion can arrive while the
					// first snapshot is staged but not materialized.
					_, _ = w.Write(car)
					w.(http.Flusher).Flush()
					close(snapshotStarted)
					select {
					case <-releaseSnapshot:
					case <-r.Context().Done():
					}
				case "/xrpc/com.atproto.sync.getRepoStatus":
					confirmations.Add(1)
					if r.URL.Query().Get("did") != did.String() {
						t.Errorf("no-interest account triggered deletion confirmation: %s", r.URL)
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": false, "status": "deleted"})
				default:
					t.Errorf("first snapshot deletion requested unexpected private method: %s", r.URL)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			sendAccounts := make(chan struct{})
			publicDeletion := jetstream.Account{DID: did.String(), Active: false, Status: "deleted", Seq: 701, Time: "2026-10-08T00:00:00Z"}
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
					select {
					case <-sendAccounts:
					case <-r.Context().Done():
						return
					}
					for i, account := range []jetstream.Account{publicDeletion, {DID: unrelated, Active: false, Status: "deleted", Seq: 702, Time: "2026-10-08T00:00:01Z"}} {
						frame, _ := json.Marshal(map[string]any{"$type": "message", "payload": map[string]any{"$type": "network.bsky.jetstream.subscribeEvents#account", "seq": 8 + i, "did": account.DID, "time": account.Time, "account": account}})
						if err := conn.Write(ctx, websocket.MessageText, frame); err != nil {
							return
						}
					}
					_, _, _ = conn.Read(ctx)
				default:
					t.Errorf("first snapshot deletion requested public archive data: %s", r.URL)
					http.NotFound(w, r)
				}
			}))
			defer public.Close()
			publicKey, err := signer.PublicKey()
			if err != nil {
				t.Fatal(err)
			}
			directory := writer.manager.opts.Directory.(*identity.MockDirectory)
			directory.Insert(identity.Identity{DID: ref.SpaceAuthority(), Handle: syntax.HandleInvalid, Keys: map[string]identity.VerificationMethod{"atproto": {Type: "Multikey", PublicKeyMultibase: publicKey.Multibase()}}})
			m, err := New(Options{Directory: directory, Client: writer.manager.opts.Client, Authorization: fixtureAuthorization(), AppURL: public.URL, Service: service, PublicJetstreamURL: public.URL, DataDir: writer.manager.opts.DataDir, AllowLoopback: true})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.Close() })
			writer.manager = m
			m.workers[ref] = writer
			m.catalogue = catalogue{service: service, revision: "selected", spaces: map[syntax.SpaceRef]struct{}{ref: {}}}
			retained := accountFixtureRecord(t, other.String())
			retained.Space = ref.String()
			runtime, sink, _ := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, m.Routes(), testSource{
				start: func(state *archive.State) error { m.state = state; return m.loadAccountCursors() },
				bootstrap: func(ctx context.Context, sink *archive.Sink) error {
					_, err := sink.Apply(ctx, events(retained), nil)
					return err
				},
			})
			accountsDone := make(chan struct{})
			go func() { defer close(accountsDone); m.consumeAccounts(ctx) }()
			defer func() { cancel(); <-accountsDone }()
			if err := m.waitAccountReady(ctx); err != nil {
				t.Fatal(err)
			}
			if phase != "inventory-first-snapshot-in-flight" {
				controlPlaneWrite(t, ctx, m, runtime.Addr(), ref, did, signer, rev, private)
			}
			refreshDone := make(chan error, 1)
			if phase != "authenticated-write-before-staging" {
				go func() { refreshDone <- writer.refresh(ctx, sink, did, nil) }()
				select {
				case <-snapshotStarted:
				case err := <-refreshDone:
					t.Fatalf("first snapshot finished before its EOF barrier: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			if found, err := m.state.HasAuthor(did.String()); err != nil || found {
				t.Fatalf("fixture already materialized first author: found=%t err=%v", found, err)
			}
			if head, err := writer.head(did); err != nil || head != nil {
				t.Fatalf("fixture already published first author head: head=%+v err=%v", head, err)
			}
			deleted.Store(true)
			close(sendAccounts)
			awaitAccountCondition(t, ctx, func() bool { m.mu.Lock(); defer m.mu.Unlock(); return m.accountReceived == 9 })
			if err := m.drainAccounts(ctx, sink); err != nil {
				t.Fatal(err)
			}
			finishSnapshot()
			if phase != "authenticated-write-before-staging" {
				select {
				case err := <-refreshDone:
					if err != nil {
						t.Fatalf("accepted deletion made an in-flight snapshot fatal: %v", err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			rows := replayAccountFixture(t, ctx, runtime)
			records, deletions := 0, 0
			for _, row := range rows {
				if row.Commit != nil {
					if row.DID == did.String() || bytes.Equal(row.Commit.RecordCBOR, private) {
						t.Fatalf("deletion before first materialization published private snapshot bytes: %+v", row)
					}
					if row.DID != other.String() || !bytes.Equal(row.Commit.RecordCBOR, retained.Payload) {
						t.Fatalf("first-author deletion changed unrelated private bytes: %+v", row)
					}
					records++
				}
				if row.Account != nil {
					if *row.Account != publicDeletion {
						t.Fatalf("consumer received invented or no-interest account lifecycle: %+v", row)
					}
					deletions++
				}
			}
			if records != 1 || deletions != 1 || confirmations.Load() != 1 {
				t.Fatalf("first-author account admission/output: retained=%d deletion=%d confirmations=%d", records, deletions, confirmations.Load())
			}
			if head, err := writer.head(did); err != nil || head != nil {
				t.Fatalf("deleted first snapshot published an author head: head=%+v err=%v", head, err)
			}
			if found, err := m.state.HasAuthor(did.String()); err != nil || found {
				t.Fatalf("deleted first snapshot entered retained-author index: found=%t err=%v", found, err)
			}
			for _, prefix := range []string{"source/deletedAccount/", "source/account/status/"} {
				if _, found, err := m.state.Get([]byte(prefix + encoded(unrelated))); err != nil || found {
					t.Fatalf("no-interest public deletion entered lifecycle/purge state under %s: found=%t err=%v", prefix, found, err)
				}
			}
			pending, err := m.state.Scan([]byte("source/account/receipt/"))
			if err != nil || len(pending) != 0 {
				t.Fatalf("account admission left filtered or applied receipts: count=%d err=%v", len(pending), err)
			}
			if phase == "authenticated-write-before-staging" {
				if stage, err := writer.newStage(did); stage != nil || err == nil {
					if stage != nil {
						stage.close()
					}
					t.Fatalf("accepted pending-author deletion admitted new staging: %v", err)
				}
				if snapshotRequests.Load() != 0 {
					t.Fatalf("pending-author deletion started private downloads: %d", snapshotRequests.Load())
				}
			}
			assertAccountCursor(t, m, accountAppliedKey, 9)
			assertWithdrawalServing(t, ctx, runtime, http.StatusOK)
		})
	}
}
