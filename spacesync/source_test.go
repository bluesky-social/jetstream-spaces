package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atcrypto/lthash"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream"
	"github.com/bluesky-social/jetstream/archive"
	"github.com/bluesky-social/jetstream/segment"
	spacesyncapi "github.com/bluesky-social/space-sync/api/spacesync"
	"github.com/bluesky-social/space-sync/internal/localnet"
	"github.com/ipfs/go-cid"
	car "github.com/ipld/go-car"
	carutil "github.com/ipld/go-car/util"
	"github.com/multiformats/go-multihash"
	cbg "github.com/whyrusleeping/cbor-gen"
)

func fixtureAuthorization() AuthorizationSource {
	return func(context.Context, AuthorizationRequest) (*Authorization, error) {
		return nil, &AuthorizationError{State: "noEligibleGrant"}
	}
}

func fixtureCID(t *testing.T, data []byte, codec uint64) cid.Cid {
	t.Helper()
	c, err := (cid.Prefix{Version: 1, Codec: codec, MhType: multihash.SHA2_256, MhLength: 32}).Sum(data)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type fixtureRecord struct {
	collection syntax.NSID
	rkey       syntax.RecordKey
	data       []byte
}

func snapshotFixture(t *testing.T, ref syntax.SpaceRef, did syntax.DID, signer atcrypto.PrivateKey, records []fixtureRecord) ([]byte, string) {
	return snapshotFixtureAt(t, ref, did, signer, records, syntax.NewTIDFromInteger(1234))
}

func snapshotFixtureAt(t *testing.T, ref syntax.SpaceRef, did syntax.DID, signer atcrypto.PrivateKey, records []fixtureRecord, rev syntax.TID) ([]byte, string) {
	t.Helper()
	hash := lthash.New()
	var index bytes.Buffer
	cw := cbg.NewCborWriter(&index)
	if err := cw.WriteMajorTypeHeader(cbg.MajMap, uint64(len(records))); err != nil {
		t.Fatal(err)
	}
	cids := make([]cid.Cid, len(records))
	for i, record := range records {
		cids[i] = fixtureCID(t, record.data, cid.DagCBOR)
		path := record.collection.String() + "/" + record.rkey.String()
		if err := cw.WriteMajorTypeHeader(cbg.MajTextString, uint64(len(path))); err != nil {
			t.Fatal(err)
		}
		index.WriteString(path)
		if err := cbg.WriteCid(cw, cids[i]); err != nil {
			t.Fatal(err)
		}
		// Fixture deliberately builds the protocol element independently of indexElement.
		hash.Add([]byte(path + "/" + cids[i].String()))
	}
	commit, err := spaces.NewCommit(hash.Sum256(), rev, ref, did)
	if err != nil {
		t.Fatal(err)
	}
	if err := commit.Sign(ref, did, signer); err != nil {
		t.Fatal(err)
	}
	var commitBlock bytes.Buffer
	if err := commit.MarshalCBOR(&commitBlock); err != nil {
		t.Fatal(err)
	}
	roots := []cid.Cid{fixtureCID(t, commitBlock.Bytes(), cid.DagCBOR), fixtureCID(t, index.Bytes(), cid.DagCBOR)}
	var output bytes.Buffer
	if err := car.WriteHeader(&car.CarHeader{Roots: roots, Version: 1}, &output); err != nil {
		t.Fatal(err)
	}
	if err := carutil.LdWrite(&output, roots[0].Bytes(), commitBlock.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := carutil.LdWrite(&output, roots[1].Bytes(), index.Bytes()); err != nil {
		t.Fatal(err)
	}
	for i, record := range records {
		if err := carutil.LdWrite(&output, cids[i].Bytes(), record.data); err != nil {
			t.Fatal(err)
		}
	}
	return output.Bytes(), rev.String()
}

func fixtureWorker(t *testing.T, ref syntax.SpaceRef, did syntax.DID, signer atcrypto.PrivateKey, handler http.Handler) *worker {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	key, err := signer.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	dir := identity.NewMockDirectory()
	dir.Insert(identity.Identity{DID: did, Handle: syntax.HandleInvalid, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: server.URL}}, Keys: map[string]identity.VerificationMethod{"atproto": {Type: "Multikey", PublicKeyMultibase: key.Multibase()}}})
	credentialKey, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	credential, err := spaces.NewCredential("fixture-credential", credentialKey)
	if err != nil {
		t.Fatal(err)
	}
	client := spaces.NewClient(spaces.ClientOptions{Directory: dir, HTTPClient: DefaultHTTPClient(true)})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	manager := &Manager{opts: Options{Directory: dir, Client: client, Authorization: fixtureAuthorization(), DataDir: t.TempDir(), MaxConcurrentSpaces: 256, MaxConcurrentPerHost: 16, FullInventoryInterval: 24 * time.Hour, AllowLoopback: true}, workers: make(map[syntax.SpaceRef]*worker), errors: make(map[string]string), deletedSpaces: make(map[syntax.SpaceRef]bool), deletedAccounts: make(map[syntax.DID]bool)}
	w := &worker{manager: manager, ref: ref, ctx: ctx, cancel: cancel, registered: registeredCredential{client.Space(ref, credential), time.Now().Add(time.Hour), time.Now().Add(time.Hour / 2), time.Now().Add(time.Hour)}}
	manager.workers[ref] = w
	return w
}

func TestSnapshotStagesOnlyAfterCleanEOFAndPreservesAddresses(t *testing.T) {
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", syntax.RecordKey(strings.Repeat("s", 512)))
	did := syntax.DID("did:web:writer.example")
	signer, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	blobCID := fixtureCID(t, []byte("blob contents are not downloaded"), cid.Raw)
	raw := []byte(`{"$type":"org.example.future","number":9007199254740993,"blob":{"$type":"blob","ref":{"$link":"` + blobCID.String() + `"},"mimeType":"image/png","size":32},"unknown":[true,{"arbitrary":"value"}]}`)
	object, err := atdata.UnmarshalJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	data, err := atdata.MarshalCBOR(object)
	if err != nil {
		t.Fatal(err)
	}
	collection := syntax.NSID("com.example." + strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 63))
	record := fixtureRecord{collection, syntax.RecordKey(strings.Repeat("r", 512)), data}
	for _, empty := range []bool{false, true} {
		records := []fixtureRecord{record}
		if empty {
			records = nil
		}
		carData, rev := snapshotFixture(t, ref, did, signer, records)
		for _, corrupt := range []bool{false, true} {
			name := "full"
			if empty {
				name = "empty"
			}
			if corrupt {
				name += "-truncated"
			}
			t.Run(name, func(t *testing.T) {
				payload := bytes.Clone(carData)
				if corrupt {
					payload = append(payload, 0x80)
				}
				w := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
					if request.URL.Path != "/xrpc/com.atproto.space.getRepo" {
						t.Errorf("unexpected source method: %s", request.URL.Path)
					}
					if request.Header.Get("Atproto-Space-Audience") != did.String() {
						t.Error("repo read did not use author audience")
					}
					response.Header().Set("Content-Type", "application/vnd.ipld.car")
					response.Write(payload)
				}))
				stage, err := w.stageSnapshot(context.Background(), did, nil)
				if corrupt {
					if err == nil || stage != nil {
						t.Fatal("partial verified snapshot escaped staging")
					}
					if !retryableSourceFailure(err) {
						t.Fatal("untrusted CAR error would terminate the app-wide source instead of retrying")
					}
					filepath.WalkDir(filepath.Join(w.manager.opts.DataDir, "staging"), func(path string, entry os.DirEntry, err error) error {
						if err == nil && entry != nil && !entry.IsDir() {
							t.Errorf("failed stage retained payload: %s", path)
						}
						return err
					})
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				defer stage.close()
				if _, err := stage.file.Seek(0, io.SeekStart); err != nil {
					t.Fatal(err)
				}
				var rows []segment.Event
				for row, err := range stage.rows(ref, did) {
					if err != nil {
						t.Fatal(err)
					}
					rows = append(rows, row)
				}
				expected := 2
				if empty {
					expected = 1
				}
				if len(rows) != expected {
					t.Fatalf("got %d rows, want %d", len(rows), expected)
				}
				if rows[0].Kind != segment.KindSync || rows[0].Space != ref.String() || rows[0].DID != did.String() || rows[0].Rev != rev {
					t.Fatal("snapshot boundary lost authenticated identity/revision")
				}
				if !empty {
					row := rows[1]
					if row.Collection != record.collection.String() || row.Rkey != record.rkey.String() || row.Rev != rev || !bytes.Equal(row.Payload, data) {
						t.Fatal("snapshot changed address, original contents or revision")
					}
				}
			})
		}
	}
}

func TestCatalogueRestartsOpaqueStalePaginationWithoutPartialScope(t *testing.T) {
	refA := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "a").String()
	refB := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "b").String()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		if r.URL.Path != "/xrpc/network.bsky.spacesync.listManagedSpaces" {
			t.Error("obsolete catalogue route")
		}
		switch n {
		case 1:
			json.NewEncoder(w).Encode(spacesyncapi.SpacesyncListManagedSpaces_Output{Service: new("did:web:app.example#space-sync"), Spaces: []string{refA}, Cursor: new("opaque-not-a-revision"), Revision: "1"})
		case 2:
			if r.URL.Query().Get("cursor") != "opaque-not-a-revision" {
				t.Error("cursor was reinterpreted")
			}
			w.WriteHeader(400)
		case 3:
			if r.URL.Query().Get("cursor") != "" {
				t.Error("stale inventory was not discarded")
			}
			json.NewEncoder(w).Encode(spacesyncapi.SpacesyncListManagedSpaces_Output{Service: new("did:web:app.example#space-sync"), Spaces: []string{refB}, Revision: "2"})
		default:
			t.Error("unexpected catalogue retry")
		}
	}))
	defer server.Close()
	cat, err := fetchCatalogue(context.Background(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if cat.revision != "2" || len(cat.spaces) != 1 {
		t.Fatal("provisional catalogue escaped pagination")
	}
	if _, present := cat.spaces[syntax.SpaceRef(refA)]; present {
		t.Fatal("stale partial catalogue source retained")
	}
}

func TestAccountPayloadKeepsInactiveReasonAndUpstreamEnvelope(t *testing.T) {
	account := jetstream.Account{DID: "did:web:writer.example", Active: false, Status: "deactivated", Seq: 901, Time: "2026-10-08T00:00:00Z"}
	payload, err := accountPayload(account)
	if err != nil {
		t.Fatal(err)
	}
	object, err := atdata.UnmarshalCBOR(payload)
	if err != nil {
		t.Fatal(err)
	}
	if object["status"] != "deactivated" || object["active"] != false || object["seq"] != int64(901) || object["time"] != account.Time {
		t.Fatal("account payload was coerced or lost genuine upstream fields")
	}
}

func TestAccountDeletionRequiresFreshCurrentPDSEvidence(t *testing.T) {
	did := syntax.DID("did:web:writer.example")
	var status atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepoStatus" || r.URL.Query().Get("did") != did.String() {
			t.Error("incorrect current-host status confirmation")
		}
		if status.Load() == 1 {
			json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": false, "status": "deleted"})
		} else {
			json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": false, "status": "deactivated"})
		}
	}))
	defer server.Close()
	dir := identity.NewMockDirectory()
	dir.Insert(identity.Identity{DID: did, Handle: syntax.HandleInvalid, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: server.URL}}})
	manager := &Manager{opts: Options{Directory: dir, AllowLoopback: true}}
	confirmed, err := manager.confirmAccountDeletion(context.Background(), did)
	if err != nil {
		t.Fatal(err)
	}
	if confirmed {
		t.Fatal("inactive PDS status was coerced into deletion")
	}
	status.Store(1)
	confirmed, err = manager.confirmAccountDeletion(context.Background(), did)
	if err != nil || !confirmed {
		t.Fatalf("did not accept actual current-host deletion: %v", err)
	}
}

type failedDIDDirectory struct{ identity.Directory }

func (d failedDIDDirectory) LookupDID(context.Context, syntax.DID) (*identity.Identity, error) {
	return nil, identity.ErrDIDResolutionFailed
}

func TestDeletedSignalDistinguishesAbsentDIDFromResolutionFailure(t *testing.T) {
	did := syntax.DID("did:web:deleted.example")
	directory := identity.NewMockDirectory()
	manager := &Manager{opts: Options{Directory: directory}}
	confirmed, err := manager.confirmAccountDeletion(context.Background(), did)
	if err != nil || !confirmed {
		t.Fatal("authoritatively absent current DID did not confirm genuine deleted signal")
	}
	manager.opts.Directory = failedDIDDirectory{directory}
	confirmed, err = manager.confirmAccountDeletion(context.Background(), did)
	if confirmed || err == nil || !retryableSourceFailure(err) {
		t.Fatal("a resolution failure was coerced into account deletion or hidden as local corruption")
	}
}

func TestConstructorAndSafeLocalNetworkPolicy(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1); w.WriteHeader(500) }))
	defer server.Close()
	manager, err := New(Options{Authorization: fixtureAuthorization(), AppURL: server.URL, PublicJetstreamURL: server.URL, DataDir: t.TempDir(), AllowLoopback: true})
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	if requests.Load() != 0 {
		t.Fatal("constructor performed network work")
	}
	for _, scenario := range []struct {
		root    string
		allowed bool
	}{
		{"http://localhost", true}, {"http://127.0.0.1", true}, {"http://[::1]", true},
		{"https://10.1.2.3", true}, {"https://192.168.1.2", true}, {"https://169.254.1.2", true},
		{"http://10.1.2.3", false}, {"http://192.168.1.2", false}, {"http://169.254.1.2", false},
		{"http://public.example", false}, {"https://public.example", false},
	} {
		_, err := localnet.LocalRootURL(scenario.root)
		if (err == nil) != scenario.allowed {
			t.Errorf("app transport policy for %s: %v", scenario.root, err)
		}
	}
	if err := localnet.ValidateLocalListen("0.0.0.0:3002"); err == nil {
		t.Fatal("public listener accepted")
	}
	if _, err := DefaultHTTPClient(false).Get(server.URL); err == nil {
		t.Fatal("loopback upstream accepted without development opt-in")
	}
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { targetHits.Add(1) }))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, http.StatusFound) }))
	defer redirect.Close()
	if _, err := DefaultHTTPClient(true).Get(redirect.URL); err == nil {
		t.Fatal("signed source redirect accepted")
	}
	if targetHits.Load() != 0 {
		t.Fatal("redirect sent traffic to unapproved target")
	}
}

func TestLocalStagingFailureIsNotAnUpstreamRetry(t *testing.T) {
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "board")
	did := syntax.DID("did:web:writer.example")
	signer, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	worker := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("local staging failure reached upstream network") }))
	if err := os.WriteFile(filepath.Join(worker.manager.opts.DataDir, "staging"), []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}
	stage, err := worker.stageSnapshot(context.Background(), did, nil)
	if err == nil || stage != nil || retryableSourceFailure(err) {
		t.Fatal("local staging failure was hidden as untrusted upstream coverage")
	}
}

func TestVerifiedStreamDoesNotDelayAcceptedSourceReceipts(t *testing.T) {
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "board")
	did := syntax.DID("did:web:writer.example")
	signer, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	records := make([]fixtureRecord, 4097)
	for i := range records {
		data, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "value": int64(i)})
		if err != nil {
			t.Fatal(err)
		}
		records[i] = fixtureRecord{"com.example.record", syntax.RecordKey(fmt.Sprintf("r%04d", i)), data}
	}
	carData, _ := snapshotFixture(t, ref, did, signer, records)
	w := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) { response.Write(carData) }))
	m := w.manager
	m.retryAt = make(map[repoID]time.Time)
	m.completed = make(map[syntax.SpaceRef]bool)
	m.errors = make(map[string]string)
	stage, err := w.stageSnapshot(context.Background(), did, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stage.close()
	if err := stage.file.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := stage.file.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	sinks := make(chan *archive.Sink, 1)
	source := testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
		run: func(ctx context.Context, sink *archive.Sink) error {
			sinks <- sink
			<-ctx.Done()
			return ctx.Err()
		},
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := archive.New(archive.Config{DataDir: m.opts.DataDir, Listener: listener, Upstream: source, MaxEventsPerBlock: 32, ShutdownTimeout: 5 * time.Second})
	if err != nil {
		listener.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	done := make(chan error, 1)
	go func() { done <- runtime.Run(ctx) }()
	defer func() { cancel(); runtime.Close(); <-done }()
	var sink *archive.Sink
	select {
	case sink = <-sinks:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.receipt(sourceReceipt{Space: ref, Repo: did}); err != nil {
		t.Fatal(err)
	}
	receipts, err := m.state.Scan([]byte("source/receipts/"))
	if err != nil || len(receipts) != 1 {
		t.Fatalf("ordinary receipt was not journaled: %v rows=%d", err, len(receipts))
	}
	mutations := append(stage.mutations, archive.Mutation{Key: receipts[0].Key, Delete: true}, archive.Mutation{Key: receipts[0].Value, Delete: true})
	paused := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	applied := make(chan error, 1)
	go func() {
		// Exercise the production source generation lock with the real verified
		// staged iterator; only its deterministic pause belongs to this test.
		m.apply.Lock()
		_, err := sink.Apply(ctx, func(yield func(segment.Event, error) bool) {
			count := 0
			for row, rowErr := range stage.rows(ref, did) {
				if !yield(row, rowErr) {
					return
				}
				count++
				if count == 2048 {
					close(paused)
					<-release
				}
			}
		}, mutations)
		m.apply.Unlock()
		applied <- err
	}()
	select {
	case <-paused:
	case <-ctx.Done():
		t.Fatal("verified producer did not reach its explicit pause")
	}
	accepted := make(chan error, 1)
	for _, receipt := range []sourceReceipt{{Space: ref, Repo: did}, {Space: ref, Deleted: true}} {
		go func() { accepted <- m.receipt(receipt) }()
		select {
		case err := <-accepted:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("source admission waited for the verified Apply iterator")
		}
	}
	_, deleted, err := m.state.Get([]byte("source/deletedSpace/" + encoded(ref.String())))
	if err != nil || !deleted {
		t.Fatalf("accepted deletion flag was not durable before producer release: %v", err)
	}
	response, err := http.Get("http://" + listener.Addr().String() + "/xrpc/network.bsky.jetstream.listSegments?protocolVersion=2")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatal("accepted deletion did not close serving before producer release")
	}
	release <- struct{}{}
	select {
	case err := <-applied:
		if !errors.Is(err, archive.ErrDeletedScope) {
			t.Fatalf("expected runtime deletion suppression, got %v", err)
		}
	case <-ctx.Done():
		t.Fatal("suppressed producer did not finish")
	}
	if head, err := w.head(did); err != nil || head != nil {
		t.Fatalf("suppressed source generation promoted its head: %v", err)
	}
	_, pending, err := m.state.Get(receipts[0].Key)
	if err != nil || !pending {
		t.Fatalf("suppressed source generation consumed its receipt: %v", err)
	}
	// A producer whose source-generation maps lag durable runtime admission
	// must also suppress ErrDeletedScope, rather than report a local failure.
	stale := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) { response.Write(carData) }))
	stale.manager.state = m.state
	stale.manager.opts.DataDir = m.opts.DataDir
	if err := stale.refresh(ctx, sink, did, nil); err != nil {
		t.Fatalf("runtime rejection of a deleted source generation became fatal: %v", err)
	}
	if err := m.drainReceipts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	remaining, err := m.state.Scan([]byte(spacePrefix(ref)))
	if err != nil || len(remaining) != 0 {
		t.Fatalf("canonical deletion retained private source state: %v rows=%d", err, len(remaining))
	}
	// Deleted generations and duplicate callbacks are successful suppression,
	// not fatal internal persistence errors or attempts to resurrect a worker.
	if err := w.refresh(ctx, sink, did, nil); err != nil {
		t.Fatal(err)
	}
	if err := m.receipt(sourceReceipt{Space: ref, Repo: did}); err != nil {
		t.Fatal(err)
	}
	response, err = http.Get("http://" + listener.Addr().String() + "/xrpc/network.bsky.jetstream.listSegments?protocolVersion=2")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatal("canonical marker/purge did not restore serving after expected suppression")
	}
}
