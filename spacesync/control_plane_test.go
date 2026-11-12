package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/bluesky-social/space-sync/protocol"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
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
	"github.com/ipfs/go-cid"
)

func controlPlaneWrite(t *testing.T, ctx context.Context, m *Manager, address string, ref syntax.SpaceRef, did syntax.DID, signer atcrypto.PrivateKey, rev string, record []byte) {
	t.Helper()
	method := syntax.NSID("com.atproto.space.notifyWrite")
	token, err := auth.SignServiceAuth(ref.SpaceAuthority(), m.notification.service, time.Minute, &method, signer)
	if err != nil {
		t.Fatal(err)
	}
	hash := lthash.New()
	hash.Add([]byte("com.example.record/same/" + fixtureCID(t, record, cid.DagCBOR).String()))
	digest := hash.Sum256()
	body, err := json.Marshal(atproto.SpaceNotifyWrite_Input{Space: ref.String(), Repo: did.String(), RepoRev: rev, Data: digest[:]})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/xrpc/"+method.String(), bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	response, err := DefaultHTTPClient(true).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("authenticated write: HTTP %d %s", response.StatusCode, body)
	}
}

func TestInventoryWithdrawalPreservesNewerAuthenticatedReceipt(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "inventory-race")
	did := syntax.DID("did:web:writer.example")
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
	initialCAR, initialRev := snapshotFixture(t, ref, did, signer, []fixtureRecord{{"com.example.record", "same", initial}})
	finalCAR, finalRev := snapshotFixtureAt(t, ref, did, signer, []fixtureRecord{{"com.example.record", "same", final}}, syntax.NewTIDFromInteger(2345))
	var writerState atomic.Int32
	writer := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch writerState.Load() {
		case 0:
			_, _ = w.Write(initialCAR)
		case 1:
			http.Error(w, "writer temporarily unavailable", http.StatusServiceUnavailable)
		default:
			_, _ = w.Write(finalCAR)
		}
	}))
	inventoryStarted := make(chan struct{})
	releaseInventory := make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(releaseInventory) })
	authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.space.listRepos" {
			t.Errorf("unexpected authority operation %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		close(inventoryStarted)
		select {
		case <-releaseInventory:
		case <-r.Context().Done():
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"repos": []any{}})
	}))
	t.Cleanup(authority.Close)
	publicKey, err := signer.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	writer.manager.opts.Directory.(*identity.MockDirectory).Insert(identity.Identity{DID: ref.SpaceAuthority(), Handle: syntax.HandleInvalid, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: authority.URL}}, Keys: map[string]identity.VerificationMethod{"atproto": {Type: "Multikey", PublicKeyMultibase: publicKey.Multibase()}}})
	m, err := New(Options{PublicOrigin: "https://app.example", Directory: writer.manager.opts.Directory, Client: writer.manager.opts.Client, Authorization: fixtureAuthorization(), App: testAppCaller{root: authority.URL}, PublicJetstreamURL: authority.URL, DataDir: writer.manager.opts.DataDir, AllowLoopback: true})
	if err != nil {
		t.Fatal(err)
	}
	writer.manager = m
	m.workers[ref] = writer
	m.catalogue = catalogue{revision: "selected", spaces: map[syntax.SpaceRef]struct{}{ref: {}}}
	runtime, sink, stop := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, append(m.Routes(), m.PublicRoutes()...), testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(ctx context.Context, sink *archive.Sink) error { return writer.refresh(ctx, sink, did, nil) },
	})
	controlPlaneWrite(t, ctx, m, runtime.Addr(), ref, did, signer, initialRev, initial)
	writerState.Store(1)
	drained := make(chan error, 1)
	go func() { drained <- m.drainReceipts(ctx, sink) }()
	select {
	case <-inventoryStarted:
	case err := <-drained:
		t.Fatalf("receipt drain did not reach authority inventory: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// The authority's absent inventory precedes this callback. It cannot retire
	// newer admitted work just because the old writer request failed.
	controlPlaneWrite(t, ctx, m, runtime.Addr(), ref, did, signer, finalRev, final)
	release.Do(func() { close(releaseInventory) })
	select {
	case err := <-drained:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	pending, err := m.state.Scan([]byte("source/receipts/"))
	if err != nil || len(pending) != 1 {
		t.Fatalf("inventory withdrawal consumed newer authenticated work: receipts=%d err=%v", len(pending), err)
	}
	if head, err := m.loadHead(ref, did); err != nil || head != nil {
		t.Fatalf("absent inventory failed to withdraw the old replica: head=%+v err=%v", head, err)
	}
	writerState.Store(2)
	if err := m.drainReceipts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	pending, err = m.state.Scan([]byte("source/receipts/"))
	if err != nil || len(pending) != 0 {
		t.Fatalf("recovered write did not consume its receipt: receipts=%d err=%v", len(pending), err)
	}
	stop()
	runtime, _, _ = launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	client, err := jetstream.Subscribe("http://"+runtime.Addr(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly(), jetstream.WithDID(did.String()), jetstream.WithCollection("com.example.record"), jetstream.WithHTTPClient(DefaultHTTPClient(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	withdrawals, recovered := 0, 0
	for batch, err := range client.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range batch.Events() {
			if event.Scope != nil {
				if event.Space != ref.String() || event.DID != did.String() || event.Scope.Operation != "repoRemoved" || event.Scope.Cause != "authorityInventoryWithdrawn" || event.Scope.LastKnownRev != initialRev {
					t.Fatalf("inventory withdrawal invented history: %+v", event)
				}
				withdrawals++
			}
			if event.Commit != nil && event.Commit.Rev == finalRev {
				if event.Space != ref.String() || event.DID != did.String() || !bytes.Equal(event.Commit.RecordCBOR, final) || event.Commit.CID != fixtureCID(t, final, cid.DagCBOR).String() {
					t.Fatal("newer authenticated receipt lost original record identity")
				}
				recovered++
			}
		}
	}
	if withdrawals != 1 || recovered != 1 {
		t.Fatalf("consumer replay after inventory race: withdrawals=%d recovered=%d", withdrawals, recovered)
	}
}

func TestAcceptedWritePreservesDeletionEligibilityAcrossRestart(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "not-yet-crawled")
	did := syntax.DID("did:web:writer.example")
	service := "did:web:app.example#space-sync"
	signer, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	publicKey, err := signer.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	directory := identity.NewMockDirectory()
	directory.Insert(identity.Identity{DID: ref.SpaceAuthority(), Handle: syntax.HandleInvalid, Keys: map[string]identity.VerificationMethod{"atproto": {Type: "Multikey", PublicKeyMultibase: publicKey.Multibase()}}})
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{}, Revision: "withdrawn"})
	}))
	t.Cleanup(app.Close)
	m, err := New(Options{PublicOrigin: "https://app.example", Directory: directory, Authorization: fixtureAuthorization(), App: testAppCaller{root: app.URL}, PublicJetstreamURL: app.URL, DataDir: t.TempDir(), AllowLoopback: true})
	if err != nil {
		t.Fatal(err)
	}
	m.catalogue = catalogue{revision: "selected", spaces: map[syntax.SpaceRef]struct{}{ref: {}}}
	m.knownSpaces[ref] = true
	runtime, sink, stop := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, append(m.Routes(), m.PublicRoutes()...), testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	record, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "version": int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	controlPlaneWrite(t, ctx, m, runtime.Addr(), ref, did, signer, syntax.NewTIDFromInteger(1234).String(), record)
	// Catalogue withdrawal can beat initial selection/coverage. Admission is
	// already durable, so restart must remember who can authenticate deletion.
	if err := m.reconcile(ctx, sink); err != nil {
		t.Fatal(err)
	}
	stop()
	public, _, _ := launchWithdrawalRuntime(t, ctx, t.TempDir(), nil, testSource{
		start:     func(*archive.State) error { return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	m, err = New(Options{PublicOrigin: "https://app.example", Directory: directory, Authorization: m.opts.Authorization, App: testAppCaller{root: app.URL}, PublicJetstreamURL: publicAccountFeedFixture(t, public), DataDir: m.opts.DataDir, AllowLoopback: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	runtime, sink, _ = launchWithdrawalRuntime(t, ctx, m.opts.DataDir, append(m.Routes(), m.PublicRoutes()...), testSource{
		start:     func(state *archive.State) error { return m.Start(ctx, state) },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
		close:     m.Close,
	})
	method := syntax.NSID("com.atproto.space.notifySpaceDeleted")
	token, err := auth.SignServiceAuth(ref.SpaceAuthority(), service, time.Minute, &method, signer)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(map[string]string{"space": ref.String()})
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
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("restart forgot accepted uncrawled space: HTTP %d %s", response.StatusCode, body)
	}
	if err := m.drainReceipts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	for _, prefix := range []string{spacePrefix(ref), "source/receipts/" + encoded(ref.String()) + "/"} {
		rows, err := m.state.Scan([]byte(prefix))
		if err != nil || len(rows) != 0 {
			t.Fatalf("authenticated deletion did not purge uncrawled accepted work: rows=%d err=%v", len(rows), err)
		}
	}
}

func TestReceiptCoalescingKeepsNotificationAdmittedDuringRefresh(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "coalescing")
	did := syntax.DID("did:web:writer.example")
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
	initialCAR, initialRev := snapshotFixture(t, ref, did, signer, []fixtureRecord{{"com.example.record", "same", initial}})
	finalCAR, finalRev := snapshotFixtureAt(t, ref, did, signer, []fixtureRecord{{"com.example.record", "same", final}}, syntax.NewTIDFromInteger(2345))
	started, released := make(chan struct{}), make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(released) })
	var snapshots atomic.Int32
	writer := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.space.getRepo" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if snapshots.Add(1) == 1 {
			close(started)
			select {
			case <-released:
			case <-r.Context().Done():
				return
			}
			_, _ = w.Write(initialCAR)
		} else {
			_, _ = w.Write(finalCAR)
		}
	}))
	publicKey, err := signer.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	writer.manager.opts.Directory.(*identity.MockDirectory).Insert(identity.Identity{DID: ref.SpaceAuthority(), Keys: map[string]identity.VerificationMethod{"atproto": {Type: "Multikey", PublicKeyMultibase: publicKey.Multibase()}}})
	m, err := New(Options{PublicOrigin: "https://app.example", Directory: writer.manager.opts.Directory, Client: writer.manager.opts.Client, Authorization: fixtureAuthorization(), App: testAppCaller{root: "http://127.0.0.1:1"}, PublicJetstreamURL: "http://127.0.0.1:1", DataDir: writer.manager.opts.DataDir, AllowLoopback: true})
	if err != nil {
		t.Fatal(err)
	}
	writer.manager = m
	m.workers[ref] = writer
	m.catalogue = catalogue{spaces: map[syntax.SpaceRef]struct{}{ref: {}}}
	runtime, sink, stop := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, append(m.Routes(), m.PublicRoutes()...), testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	controlPlaneWrite(t, ctx, m, runtime.Addr(), ref, did, signer, initialRev, initial)
	controlPlaneWrite(t, ctx, m, runtime.Addr(), ref, did, signer, initialRev, initial)
	drained := make(chan error, 1)
	go func() { drained <- m.drainReceipts(ctx, sink) }()
	select {
	case <-started:
	case err := <-drained:
		t.Fatalf("coalesced refresh did not begin: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	controlPlaneWrite(t, ctx, m, runtime.Addr(), ref, did, signer, finalRev, final)
	release.Do(func() { close(released) })
	select {
	case err := <-drained:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if rows, err := m.state.Scan([]byte("source/receipts/")); err != nil || len(rows) != 1 || snapshots.Load() != 1 {
		t.Fatalf("coalescing lost later work or duplicated refresh: receipts=%d snapshots=%d err=%v", len(rows), snapshots.Load(), err)
	}
	if err := m.drainReceipts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	if rows, err := m.state.Scan([]byte("source/receipts/")); err != nil || len(rows) != 0 || snapshots.Load() != 2 {
		t.Fatalf("later callback did not recover latest state: receipts=%d snapshots=%d err=%v", len(rows), snapshots.Load(), err)
	}
	stop()
	runtime, _, _ = launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	client, err := jetstream.Subscribe("http://"+runtime.Addr(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly(), jetstream.WithDID(did.String()), jetstream.WithCollection("com.example.record"), jetstream.WithHTTPClient(DefaultHTTPClient(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	recovered := 0
	for batch, err := range client.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range batch.Events() {
			if event.Commit != nil && event.Commit.Rev == finalRev {
				if event.Space != ref.String() || event.DID != did.String() || !bytes.Equal(event.Commit.RecordCBOR, final) || event.Commit.CID != fixtureCID(t, final, cid.DagCBOR).String() {
					t.Fatal("coalescing changed original record identity")
				}
				recovered++
			}
		}
	}
	if recovered != 1 {
		t.Fatalf("coalescing lost newer callback in consumer replay: recovered=%d", recovered)
	}
}

func TestStartupRejectsCorruptReceiptHistoryBeforeDiscovery(t *testing.T) {
	t.Parallel()

	for _, scenario := range []string{"missing-payload", "malformed-payload", "mismatched-space", "mismatched-pointer", "invalid-index-space"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "receipt-history")
			other := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "other")
			did := syntax.DID("did:web:writer.example")
			var discoveryCalls atomic.Int32
			app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				discoveryCalls.Add(1)
				_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{}, Revision: "1"})
			}))
			defer app.Close()
			m, err := New(Options{PublicOrigin: "https://app.example", Authorization: fixtureAuthorization(), App: testAppCaller{root: app.URL}, PublicJetstreamURL: app.URL, DataDir: t.TempDir(), AllowLoopback: true})
			if err != nil {
				t.Fatal(err)
			}
			indexKey := "source/receipts/" + encoded(ref.String()) + "/" + encoded(did.String()) + "/accepted"
			payloadKey := repoPrefix(ref, did) + "receipt/accepted"
			receipt := sourceReceipt{Space: ref, Repo: did}
			if scenario == "mismatched-space" {
				receipt.Space = other
			}
			if scenario == "mismatched-pointer" {
				payloadKey = repoPrefix(other, did) + "receipt/accepted"
			}
			if scenario == "invalid-index-space" {
				indexKey = "source/receipts/" + encoded("not-a-space") + "/" + encoded(did.String()) + "/accepted"
			}
			payload, err := json.Marshal(receipt)
			if err != nil {
				t.Fatal(err)
			}
			if scenario == "malformed-payload" {
				payload = []byte(`{`)
			}
			mutations := []archive.Mutation{{Key: []byte(indexKey), Value: []byte(payloadKey)}}
			if scenario != "missing-payload" {
				mutations = append(mutations, archive.Mutation{Key: []byte(payloadKey), Value: payload})
			}
			var state *archive.State
			launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
				start: func(sourceState *archive.State) error { state = sourceState; return nil },
				bootstrap: func(ctx context.Context, sink *archive.Sink) error {
					_, err := sink.Apply(ctx, events(), mutations)
					return err
				},
			})
			t.Cleanup(func() { _ = m.Close() })
			if err := m.Start(ctx, state); err == nil {
				t.Fatal("corrupt durable receipt history started as healthy")
			}
			if discoveryCalls.Load() != 0 {
				t.Fatalf("corrupt receipt recovery reached network discovery: requests=%d", discoveryCalls.Load())
			}
		})
	}
}
