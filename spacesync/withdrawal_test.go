package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/bluesky-social/space-sync/protocol"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces/lthash"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/space-sync/jetstream"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/bluesky-social/space-sync/jetstream/segment"
	"github.com/ipfs/go-cid"
)

// Source lifecycle and the explicit generation-lock pause are the only seams.
// Notifications use genuine authority signatures; snapshots, admission, restart,
// canonical scope events, segment rewrites and source-state purge are production.
func TestWithdrawalPreservesAuthenticatedDeletionAcrossRestart(t *testing.T) {
	t.Parallel()

	for _, scenario := range []string{"overlapping-callback", "missing-receipt-recovery", "missing-payload-recovery", "late-callback"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "withdrawn")
			other := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "unrelated")
			did := syntax.DID("did:web:writer.example")
			service := "did:web:app.example#space-sync"
			signer, err := atcrypto.GeneratePrivateKeyP256()
			if err != nil {
				t.Fatal(err)
			}
			data, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "private": "original payload"})
			if err != nil {
				t.Fatal(err)
			}
			carData, rev := snapshotFixture(t, ref, did, signer, []fixtureRecord{{"com.example.record", "same", data}})
			otherCAR, _ := snapshotFixture(t, other, did, signer, []fixtureRecord{{"com.example.record", "same", data}})
			writer := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(carData) }))
			unrelated := fixtureWorker(t, other, did, signer, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(otherCAR) }))
			app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{}, Revision: "withdrawn"})
			}))
			t.Cleanup(app.Close)
			m, err := New(Options{PublicOrigin: "https://app.example", Directory: writer.manager.opts.Directory, Authorization: fixtureAuthorization(), App: testAppCaller{root: app.URL}, PublicJetstreamURL: app.URL, DataDir: writer.manager.opts.DataDir, AllowLoopback: true})
			if err != nil {
				t.Fatal(err)
			}
			authorityKey, err := atcrypto.GeneratePrivateKeyP256()
			if err != nil {
				t.Fatal(err)
			}
			publicKey, err := authorityKey.PublicKey()
			if err != nil {
				t.Fatal(err)
			}
			m.opts.Directory.(*identity.MockDirectory).Insert(identity.Identity{DID: ref.SpaceAuthority(), Handle: syntax.HandleInvalid, Keys: map[string]identity.VerificationMethod{"atproto": {Type: "Multikey", PublicKeyMultibase: publicKey.Multibase()}}})
			writer.manager, unrelated.manager = m, m
			m.workers[ref], m.workers[other] = writer, unrelated
			m.catalogue = catalogue{revision: "selected", spaces: map[syntax.SpaceRef]struct{}{ref: {}}}
			m.knownSpaces[ref] = true
			runtime, sink, stop := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, append(m.Routes(), m.PublicRoutes()...), testSource{
				start: func(state *archive.State) error { m.state = state; return nil },
				bootstrap: func(ctx context.Context, sink *archive.Sink) error {
					if err := writer.refresh(ctx, sink, did, nil); err != nil {
						return err
					}
					if err := unrelated.refresh(ctx, sink, did, nil); err != nil {
						return err
					}
					_, err := sink.Apply(ctx, events(), []archive.Mutation{
						{Key: []byte("source/catalogue/" + encoded(ref.String())), Value: []byte(ref.String())},
						{Key: []byte("source/knownSpace/" + encoded(ref.String())), Value: []byte(ref.String())},
					})
					return err
				},
			})
			if err := runtime.WaitReady(ctx); err != nil {
				t.Fatal(err)
			}
			notify := func() {
				t.Helper()
				method := syntax.NSID("com.atproto.space.notifySpaceDeleted")
				token, err := auth.SignServiceAuth(ref.SpaceAuthority(), service, time.Minute, &method, authorityKey)
				if err != nil {
					t.Fatal(err)
				}
				body, err := json.Marshal(map[string]string{"space": ref.String()})
				if err != nil {
					t.Fatal(err)
				}
				// The callback must complete while withdrawal owns both work and the
				// paused generation lock; it cannot wait for Sink.Apply to finish.
				callbackCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				req, err := http.NewRequestWithContext(callbackCtx, http.MethodPost, "http://"+runtime.Addr()+"/xrpc/"+method.String(), bytes.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer "+token)
				response, err := DefaultHTTPClient(true).Do(req)
				if err != nil {
					t.Fatalf("authenticated deletion callback did not return before withdrawal release: %v", err)
				}
				defer func() { _ = response.Body.Close() }()
				if response.StatusCode != http.StatusNoContent {
					body, _ := io.ReadAll(response.Body)
					t.Fatalf("authenticated deletion callback: HTTP %d %s", response.StatusCode, body)
				}
			}
			if scenario == "overlapping-callback" {
				m.apply.Lock()
				var release sync.Once
				t.Cleanup(func() { release.Do(m.apply.Unlock) })
				withdrawn := make(chan error, 1)
				go func() {
					withdrawn <- m.reconcile(ctx, sink)
				}()
				select {
				case <-writer.ctx.Done():
				case <-ctx.Done():
					t.Fatal("withdrawal never reached its generation-lock pause")
				}
				notify()
				assertWithdrawalServing(t, ctx, runtime, http.StatusServiceUnavailable)
				release.Do(m.apply.Unlock)
				select {
				case err := <-withdrawn:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			} else {
				if err := m.reconcile(ctx, sink); err != nil {
					t.Fatal(err)
				}
				notify()
			}
			assertWithdrawalServing(t, ctx, runtime, http.StatusServiceUnavailable)
			if scenario == "missing-receipt-recovery" || scenario == "missing-payload-recovery" {
				// Durable authenticated deletion proof must recover independently
				// of missing canonical work or a dangling legacy receipt pointer.
				rows, err := m.state.Scan([]byte("source/receipts/" + encoded(ref.String()) + "/"))
				if err != nil {
					t.Fatal(err)
				}
				var mutations []archive.Mutation
				for _, row := range rows {
					mutations = append(mutations, archive.Mutation{Key: row.Value, Delete: true})
					if scenario == "missing-receipt-recovery" {
						mutations = append(mutations, archive.Mutation{Key: row.Key, Delete: true})
					}
				}
				if _, err := sink.Apply(ctx, events(), mutations); err != nil {
					t.Fatal(err)
				}
			}
			stop()
			public, _, _ := launchWithdrawalRuntime(t, ctx, t.TempDir(), nil, testSource{start: func(*archive.State) error { return nil }, bootstrap: func(context.Context, *archive.Sink) error { return nil }})
			if err := public.WaitReady(ctx); err != nil {
				t.Fatal(err)
			}
			restarted, err := New(Options{PublicOrigin: "https://app.example", Directory: m.opts.Directory, Authorization: m.opts.Authorization, App: testAppCaller{root: app.URL}, PublicJetstreamURL: publicAccountFeedFixture(t, public), DataDir: m.opts.DataDir, AllowLoopback: true})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = restarted.Close() })
			runtime, sink, stop = launchWithdrawalRuntime(t, ctx, m.opts.DataDir, append(restarted.Routes(), restarted.PublicRoutes()...), testSource{
				start:     func(state *archive.State) error { return restarted.Start(ctx, state) },
				bootstrap: func(context.Context, *archive.Sink) error { return nil },
				close:     restarted.Close,
			})
			assertWithdrawalServing(t, ctx, runtime, http.StatusServiceUnavailable)
			// Create a real on-disk stage after Start clears crash leftovers, so
			// this assertion covers canonical purge rather than startup cleanup.
			stage := filepath.Join(m.opts.DataDir, "staging", archive.StagingSpaceID(ref.String()), archive.StagingAuthorID(did.String()), "in-progress.car")
			if err := os.MkdirAll(filepath.Dir(stage), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(stage, carData, 0600); err != nil {
				t.Fatal(err)
			}
			if err := restarted.drainReceipts(ctx, sink); err != nil {
				t.Fatal(err)
			}
			assertWithdrawalServing(t, ctx, runtime, http.StatusOK)
			if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("canonical space deletion retained physical staging: %v", err)
			}
			for _, prefix := range []string{spacePrefix(ref), "source/receipts/" + encoded(ref.String()) + "/"} {
				rows, err := sink.State().Scan([]byte(prefix))
				if err != nil || len(rows) != 0 {
					t.Fatalf("canonical purge retained private source state under %s: rows=%d err=%v", prefix, len(rows), err)
				}
			}
			client, err := jetstream.Subscribe("http://"+runtime.Addr(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly(), jetstream.WithDID(did.String()), jetstream.WithCollection("com.example.record"), jetstream.WithHTTPClient(DefaultHTTPClient(true)))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.Close() }()
			markers, retained := 0, 0
			for batch, err := range client.Events(ctx) {
				if err != nil {
					t.Fatal(err)
				}
				for _, event := range batch.Events() {
					if event.Space == ref.String() {
						if event.Scope == nil || event.Scope.Operation != "spaceDeleted" || event.Scope.Cause != "authenticatedAuthority" || event.DID != "" || event.Scope.LastKnownRev != "" {
							t.Fatalf("purge retained private payload or invented authored history: %+v", event)
						}
						markers++
					}
					if event.Space == other.String() && event.Commit != nil {
						if event.DID != did.String() || event.Commit.Rev != rev || event.Commit.CID != fixtureCID(t, data, cid.DagCBOR).String() || !bytes.Equal(event.Commit.RecordCBOR, data) {
							t.Fatal("unrelated space lost original identity, revision, CID or CBOR")
						}
						retained++
					}
				}
			}
			if markers != 1 || retained != 1 {
				t.Fatalf("filtered aggregate replay: canonical deletions=%d unrelated records=%d", markers, retained)
			}
			stop()
			assertWithdrawalPhysicalPurge(t, m.opts.DataDir, ref, other, data)
		})
	}
}

func launchWithdrawalRuntime(t *testing.T, ctx context.Context, dir string, routes []archive.Route, source testSource, options ...func(*archive.Config)) (*archive.Runtime, *archive.Sink, func()) {
	t.Helper()
	sinks := make(chan *archive.Sink, 1)
	source.run = func(ctx context.Context, sink *archive.Sink) error { sinks <- sink; <-ctx.Done(); return ctx.Err() }
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := archive.Config{DataDir: dir, Listener: listener, Upstream: source, Routes: routes, LogOutput: io.Discard, MaxEventsPerBlock: 2, ShutdownTimeout: 5 * time.Second}
	for _, option := range options {
		option(&cfg)
	}
	runtime, err := archive.New(cfg)
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- runtime.Run(runCtx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			if err := runtime.Close(); err != nil {
				t.Error(err)
			}
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(stop)
	select {
	case sink := <-sinks:
		return runtime, sink, stop
	case err := <-done:
		done <- err
		t.Fatalf("runtime exited before steady source: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return nil, nil, stop
}

func assertWithdrawalServing(t *testing.T, ctx context.Context, runtime *archive.Runtime, want int) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+runtime.Addr()+"/xrpc/network.bsky.jetstream.spaces.listSegments?protocolVersion=2", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := DefaultHTTPClient(true).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != want {
		t.Fatalf("aggregate serving HTTP %d, want %d", response.StatusCode, want)
	}
}

func assertWithdrawalPhysicalPurge(t *testing.T, dir string, deleted, retained syntax.SpaceRef, data []byte) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "segments", "seg_*.jss"))
	if err != nil || len(files) == 0 {
		t.Fatalf("physical archive files=%d err=%v", len(files), err)
	}
	markers, records := 0, 0
	inspect := func(rows []segment.Event) error {
		for _, row := range rows {
			if row.Space == deleted.String() {
				if row.Kind != segment.KindScope {
					t.Fatalf("physical archive retained deleted private payload: %+v", row)
				}
				scope, err := segment.UnmarshalScope(row.Payload)
				if err != nil || scope.Operation != "spaceDeleted" {
					t.Fatalf("physical archive retained noncanonical deleted scope: %v", err)
				}
				markers++
			}
			if row.Space == retained.String() && row.Kind.IsMaterialization() {
				if !bytes.Equal(row.Payload, data) {
					t.Fatal("physical purge changed unrelated CBOR")
				}
				records++
			}
		}
		return nil
	}
	for _, path := range files {
		reader, err := segment.Open(segment.ReaderConfig{Path: path})
		if errors.Is(err, segment.ErrActiveSegment) {
			if err := segment.WalkActive(path, inspect); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		for i := range reader.Blocks() {
			rows, err := reader.DecodeBlock(i)
			if err != nil {
				_ = reader.Close()
				t.Fatal(err)
			}
			if err := inspect(rows); err != nil {
				_ = reader.Close()
				t.Fatal(err)
			}
		}
		if err := reader.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if markers != 1 || records != 1 {
		t.Fatalf("physical archive: canonical deletions=%d unrelated records=%d", markers, records)
	}
}

func TestWithdrawalKeepsNewerAuthenticatedWriteForReselection(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "reselected")
	did := syntax.DID("did:web:writer.example")
	service := "did:web:app.example#space-sync"
	signer, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	initial, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "version": int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	final, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "version": int64(2)})
	if err != nil {
		t.Fatal(err)
	}
	initialCAR, _ := snapshotFixture(t, ref, did, signer, []fixtureRecord{{"com.example.record", "same", initial}})
	finalCAR, finalRev := snapshotFixtureAt(t, ref, did, signer, []fixtureRecord{{"com.example.record", "same", final}}, syntax.NewTIDFromInteger(2345))
	writer := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(initialCAR) }))
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{}, Revision: "withdrawn"})
	}))
	t.Cleanup(app.Close)
	m, err := New(Options{PublicOrigin: "https://app.example", Directory: writer.manager.opts.Directory, Authorization: fixtureAuthorization(), App: testAppCaller{root: app.URL}, PublicJetstreamURL: app.URL, DataDir: writer.manager.opts.DataDir, AllowLoopback: true})
	if err != nil {
		t.Fatal(err)
	}
	publicKey, err := signer.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	m.opts.Directory.(*identity.MockDirectory).Insert(identity.Identity{DID: ref.SpaceAuthority(), Handle: syntax.HandleInvalid, Keys: map[string]identity.VerificationMethod{"atproto": {Type: "Multikey", PublicKeyMultibase: publicKey.Multibase()}}})
	writer.manager = m
	m.workers[ref] = writer
	m.catalogue = catalogue{revision: "selected", spaces: map[syntax.SpaceRef]struct{}{ref: {}}}
	m.knownSpaces[ref] = true
	runtime, sink, stop := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, append(m.Routes(), m.PublicRoutes()...), testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(ctx context.Context, sink *archive.Sink) error { return writer.refresh(ctx, sink, did, nil) },
	})
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	method := syntax.NSID("com.atproto.space.notifyWrite")
	token, err := auth.SignServiceAuth(ref.SpaceAuthority(), service, time.Minute, &method, signer)
	if err != nil {
		t.Fatal(err)
	}
	hash := lthash.New()
	hash.Add([]byte("com.example.record/same/" + fixtureCID(t, final, cid.DagCBOR).String()))
	digest := hash.Sum256()
	body, err := json.Marshal(atproto.SpaceNotifyWrite_Input{Space: ref.String(), Repo: did.String(), RepoRev: finalRev, Data: digest[:]})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+runtime.Addr()+"/xrpc/"+method.String(), bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	response, err := DefaultHTTPClient(true).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("authenticated newer write: HTTP %d", response.StatusCode)
	}
	if err := m.reconcile(ctx, sink); err != nil {
		t.Fatal(err)
	}
	// Restore source selection with a fresh genuine credential and signed head.
	// Receipt drain, not a full crawl or manual refresh, must publish the update.
	selected := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(finalCAR) }))
	selected.manager = m
	m.workers[ref] = selected
	m.catalogue.spaces[ref] = struct{}{}
	if err := m.drainReceipts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	// SnapshotOnly intentionally excludes active-segment events. A clean
	// restart seals the actual receipt-generated output without adding events
	// or bypassing publication, so the bounded replay can check it completely.
	stop()
	runtime, _, _ = launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	client, err := jetstream.Subscribe("http://"+runtime.Addr(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly(), jetstream.WithDID(did.String()), jetstream.WithCollection("com.example.record"), jetstream.WithHTTPClient(DefaultHTTPClient(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	newer := 0
	for batch, err := range client.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range batch.Events() {
			if event.Commit != nil && event.Commit.Rev == finalRev {
				if event.Space != ref.String() || event.DID != did.String() || event.Commit.CID != fixtureCID(t, final, cid.DagCBOR).String() || !bytes.Equal(event.Commit.RecordCBOR, final) {
					t.Fatal("reselected receipt changed original author, namespace, CID or CBOR")
				}
				newer++
			}
		}
	}
	if newer != 1 {
		t.Fatalf("withdrawal lost accepted newer write: replayed records=%d", newer)
	}
}
