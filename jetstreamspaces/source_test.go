package jetstreamspaces

import (
	"bytes"
	"context"
	"encoding/json"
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

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces/lthash"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/internal/appwire"
	"github.com/bluesky-social/jetstream-spaces/internal/testhttp"
	jetstream "github.com/bluesky-social/jetstream-spaces/jetstream"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/bluesky-social/jetstream-spaces/protocol"
	"github.com/bluesky-social/jetstream-spaces/spaces"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fixtureAuthorization() AuthorizationSource {
	return func(context.Context, AuthorizationRequest) (*Authorization, error) {
		return nil, &AuthorizationError{State: "noEligibleGrant"}
	}
}

func fixtureCID(t *testing.T, data []byte, codec uint64) cid.Cid {
	t.Helper()
	c, err := (cid.Prefix{Version: 1, Codec: codec, MhType: multihash.SHA2_256, MhLength: 32}).Sum(data)
	require.NoError(t, err)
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
	for _, record := range records {
		c := fixtureCID(t, record.data, cid.DagCBOR)
		// Build the protocol element independently of production indexElement.
		hash.Add([]byte(record.collection.String() + "/" + record.rkey.String() + "/" + c.String()))
	}
	output, err := fixtureSTARSnapshot(ref, did, rev, hash.Sum256(), records)
	require.NoError(t, err)
	return output, rev.String()
}

func fixtureWorker(t *testing.T, ref syntax.SpaceRef, did syntax.DID, signer atcrypto.PrivateKey, handler http.Handler) *worker {
	t.Helper()
	host := newFixtureHost(t)
	server := httptest.NewServer(host.handler(handler))
	t.Cleanup(server.Close)
	dir := identity.NewMockDirectory()
	dir.Insert(host.identity(did, server.URL, signer))
	authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.space.listWriters" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(atproto.SpaceListWriters_Output{Repos: []*atproto.SpaceListWriters_Output_Repos_Elem{{SpaceDefs_RepoWrite: &atproto.SpaceDefs_RepoWrite{Repo: did.String(), RepoRev: syntax.NewTIDFromInteger(1).String(), SpaceRev: syntax.NewTIDNow(0).String(), Data: make([]byte, 32)}}}})
	}))
	t.Cleanup(authority.Close)
	if ref.SpaceAuthority() != did {
		dir.Insert(identity.Identity{DID: ref.SpaceAuthority(), Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: authority.URL}}})
	}

	credentialKey, err := atcrypto.GeneratePrivateKeyP256()
	require.NoError(t, err)
	credential, err := spaces.NewCredential("fixture-credential", credentialKey)
	require.NoError(t, err)
	client := spaces.NewClient(spaces.ClientOptions{Directory: dir, HTTPClient: DefaultHTTPClient(true)})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	manager := &Manager{opts: Options{PublicOrigin: "https://app.example", Directory: dir, Client: client, Authorization: fixtureAuthorization(), DataDir: t.TempDir(), MaxConcurrentSpaces: 256, MaxConcurrentPerHost: 16, FullInventoryInterval: 24 * time.Hour, AllowLoopback: true}, workers: make(map[syntax.SpaceRef]*worker), errors: make(map[string]string), deletedSpaces: make(map[syntax.SpaceRef]bool), deletedAccounts: make(map[syntax.DID]bool)}
	manager.notification, err = newNotificationConfig(manager.opts.PublicOrigin, manager.opts.AllowLoopback)
	require.NoError(t, err)
	w := &worker{manager: manager, ref: ref, ctx: ctx, cancel: cancel, registered: registeredCredential{client.Space(ref, credential), time.Now().Add(time.Hour), time.Now().Add(time.Hour / 2), time.Now().Add(time.Hour)}}
	manager.workers[ref] = w
	return w
}

func TestSnapshotStagesOnlyAfterCleanEOFAndPreservesAddresses(t *testing.T) {
	t.Parallel()

	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", syntax.RecordKey(strings.Repeat("s", 512)))
	did := syntax.DID("did:web:writer.example")
	signer, err := atcrypto.GeneratePrivateKeyP256()
	require.NoError(t, err)
	blobCID := fixtureCID(t, []byte("blob contents are not downloaded"), cid.Raw)
	raw := []byte(`{"$type":"org.example.future","number":9007199254740993,"blob":{"$type":"blob","ref":{"$link":"` + blobCID.String() + `"},"mimeType":"image/png","size":32},"unknown":[true,{"arbitrary":"value"}]}`)
	object, err := atdata.UnmarshalJSON(raw)
	require.NoError(t, err)
	data, err := atdata.MarshalCBOR(object)
	require.NoError(t, err)
	collection := syntax.NSID("com.example." + strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 63))
	record := fixtureRecord{collection, syntax.RecordKey(strings.Repeat("r", 512)), data}
	for _, empty := range []bool{false, true} {
		records := []fixtureRecord{record}
		if empty {
			records = nil
		}
		carData, rev := snapshotFixture(t, ref, did, signer, records)
		for _, failure := range []string{"", "truncated", "missing-mac", "bad-mac", "wrong-digest"} {
			name := "full"
			if empty {
				name = "empty"
			}
			if failure != "" {
				name += "-" + failure
			}
			t.Run(name, func(t *testing.T) {
				payload := bytes.Clone(carData)
				switch failure {
				case "truncated":
					payload = append(payload, 0x80)
				case "wrong-digest":
					var err error
					payload, err = fixtureSTARSnapshot(ref, did, syntax.TID(rev), [32]byte{}, records)
					require.NoError(t, err)
				}
				w := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
					if request.URL.Path != "/xrpc/com.atproto.space.getRepo" {
						t.Errorf("unexpected source method: %s", request.URL.Path)
					}
					assert.Equal(t, did.String(), request.Header.Get("Atproto-Space-Audience"), "repo read did not use author audience")
					switch failure {
					case "missing-mac":
						fixtureMACFault(response, "missing")
					case "bad-mac":
						fixtureMACFault(response, "bad")
					}
					response.Header().Set("Content-Type", "application/vnd.atproto.star")
					if _, err := response.Write(payload); err != nil {
						t.Error(err)
					}
				}))
				stage, err := w.stageSnapshot(context.Background(), did, nil)
				if failure != "" {
					require.False(t, err == nil || stage != nil, "untrusted snapshot escaped staging")
					require.True(t, retryableSourceFailure(err), "untrusted STAR error would terminate the app-wide source instead of retrying")
					require.NoError(t, filepath.WalkDir(filepath.Join(w.manager.opts.DataDir, "staging"), func(path string, entry os.DirEntry, err error) error {
						assert.False(t, err == nil && entry != nil && !entry.IsDir(), "failed stage retained payload: %s", path)
						return err
					}))
					return
				}
				require.NoError(t, err)
				defer stage.close()
				if _, err := stage.file.Seek(0, io.SeekStart); err != nil {
					t.Fatal(err)
				}
				var rows []segment.Event
				for row, err := range stage.rows(ref, did) {
					require.NoError(t, err)
					rows = append(rows, row)
				}
				expected := 2
				if empty {
					expected = 1
				}
				require.Len(t, rows, expected, "got %d rows, want %d", len(rows), expected)
				require.False(t, rows[0].Kind != segment.KindSync || rows[0].Space != ref.String() || rows[0].DID != did.String() || rows[0].Rev != rev, "snapshot boundary lost authenticated identity/revision")
				if !empty {
					row := rows[1]
					require.False(t, row.Collection != record.collection.String() || row.Rkey != record.rkey.String() || row.Rev != rev || !bytes.Equal(row.Payload, data), "snapshot changed address, original contents or revision")
				}
			})
		}
	}
}

func TestCatalogueRestartsOpaqueStalePaginationWithoutPartialScope(t *testing.T) {
	t.Parallel()

	refA := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "a").String()
	refB := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "b").String()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		assert.Equal(t, "/_test/app.listManagedSpaces", r.URL.Path, "obsolete catalogue route")
		switch n {
		case 1:
			assert.NoError(t, json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{refA}, Cursor: new("opaque-not-a-revision"), Revision: "1"}))
		case 2:
			assert.Equal(t, "opaque-not-a-revision", r.URL.Query().Get("cursor"), "cursor was reinterpreted")
			w.WriteHeader(400)
		case 3:
			assert.Empty(t, r.URL.Query().Get("cursor"), "stale inventory was not discarded")
			assert.NoError(t, json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{refB}, Revision: "2"}))
		default:
			t.Error("unexpected catalogue retry")
		}
	}))
	defer server.Close()
	cat, err := fetchCatalogue(context.Background(), testAppCaller{root: server.URL})
	require.NoError(t, err)
	require.False(t, cat.revision != "2" || len(cat.spaces) != 1, "provisional catalogue escaped pagination")
	if _, present := cat.spaces[syntax.SpaceRef(refA)]; present {
		t.Fatal("stale partial catalogue source retained")
	}
}

func TestAccountPayloadKeepsInactiveReasonAndUpstreamEnvelope(t *testing.T) {
	t.Parallel()

	account := jetstream.Account{DID: "did:web:writer.example", Active: false, Status: "deactivated", Seq: 901, Time: "2026-10-08T00:00:00Z"}
	payload, err := accountPayload(account)
	require.NoError(t, err)
	object, err := atdata.UnmarshalCBOR(payload)
	require.NoError(t, err)
	require.False(t, object["status"] != "deactivated" || object["active"] != false || object["seq"] != int64(901) || object["time"] != account.Time, "account payload was coerced or lost genuine upstream fields")
}

func TestAccountDeletionRequiresFreshCurrentPDSEvidence(t *testing.T) {
	t.Parallel()

	did := syntax.DID("did:web:writer.example")
	var status atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.False(t, r.URL.Path != "/xrpc/com.atproto.sync.getRepoStatus" || r.URL.Query().Get("did") != did.String(), "incorrect current-host status confirmation")
		if status.Load() == 1 {
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": false, "status": "deleted"}))
		} else {
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": false, "status": "deactivated"}))
		}
	}))
	defer server.Close()
	dir := identity.NewMockDirectory()
	dir.Insert(identity.Identity{DID: did, Handle: syntax.HandleInvalid, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: server.URL}}})
	manager := &Manager{opts: Options{PublicOrigin: "https://app.example", Directory: dir, AllowLoopback: true}}
	confirmed, err := manager.confirmAccountDeletion(context.Background(), did)
	require.NoError(t, err)
	require.False(t, confirmed, "inactive PDS status was coerced into deletion")
	status.Store(1)
	confirmed, err = manager.confirmAccountDeletion(context.Background(), did)
	require.False(t, err != nil || !confirmed, "did not accept actual current-host deletion: %v", err)
}

type failedDIDDirectory struct{ identity.Directory }

func (d failedDIDDirectory) LookupDID(context.Context, syntax.DID) (*identity.Identity, error) {
	return nil, identity.ErrDIDResolutionFailed
}

func TestDeletedSignalDistinguishesAbsentDIDFromResolutionFailure(t *testing.T) {
	t.Parallel()

	did := syntax.DID("did:web:deleted.example")
	directory := identity.NewMockDirectory()
	manager := &Manager{opts: Options{PublicOrigin: "https://app.example", Directory: directory}}
	confirmed, err := manager.confirmAccountDeletion(context.Background(), did)
	require.False(t, err != nil || !confirmed, "authoritatively absent current DID did not confirm genuine deleted signal")
	manager.opts.Directory = failedDIDDirectory{directory}
	confirmed, err = manager.confirmAccountDeletion(context.Background(), did)
	require.False(t, confirmed || err == nil || !retryableSourceFailure(err), "a resolution failure was coerced into account deletion or hidden as local corruption")
}

func TestConstructorAndSafeLocalNetworkPolicy(t *testing.T) {
	t.Parallel()

	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1); w.WriteHeader(500) }))
	defer server.Close()
	manager, err := New(Options{PublicOrigin: "https://app.example", Authorization: fixtureAuthorization(), App: testAppCaller{root: server.URL}, PublicJetstreamURL: server.URL, DataDir: t.TempDir(), AllowLoopback: true})
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, manager.Close())
	}()
	require.Equal(t, int32(0), requests.Load(), "constructor performed network work")
	for _, scenario := range []struct {
		root    string
		allowed bool
	}{
		{"http://localhost", true}, {"http://127.0.0.1", true}, {"http://[::1]", true},
		{"http://jetstream-spaces:3002", true}, {"https://10.1.2.3", true}, {"http://192.168.1.2", true},
		{"ws://localhost", false}, {"http://localhost/path", false}, {"http://user:pass@localhost", false},
	} {
		_, err := appwire.RootURL(scenario.root)
		if (err == nil) != scenario.allowed {
			t.Errorf("app transport policy for %s: %v", scenario.root, err)
		}
	}
	local, err := appwire.ValidateListenAddr("127.0.0.1:3002")
	require.NoError(t, err)
	require.True(t, local)
	local, err = appwire.ValidateListenAddr("0.0.0.0:3002")
	require.NoError(t, err)
	require.False(t, local)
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
	require.Equal(t, int32(0), targetHits.Load(), "redirect sent traffic to unapproved target")
}

func TestLocalStagingFailureIsNotAnUpstreamRetry(t *testing.T) {
	t.Parallel()

	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "board")
	did := syntax.DID("did:web:writer.example")
	signer, err := atcrypto.GeneratePrivateKeyP256()
	require.NoError(t, err)
	worker := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("local staging failure reached upstream network") }))
	require.NoError(t, os.WriteFile(filepath.Join(worker.manager.opts.DataDir, "staging"), []byte("not a directory"), 0600))
	stage, err := worker.stageSnapshot(context.Background(), did, nil)
	require.False(t, err == nil || stage != nil || retryableSourceFailure(err), "local staging failure was hidden as untrusted upstream coverage")
}

func TestVerifiedStreamDoesNotDelayAcceptedSourceReceipts(t *testing.T) {
	t.Parallel()

	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "board")
	did := syntax.DID("did:web:writer.example")
	signer, err := atcrypto.GeneratePrivateKeyP256()
	require.NoError(t, err)
	records := make([]fixtureRecord, 4097)
	for i := range records {
		data, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "value": int64(i)})
		require.NoError(t, err)
		records[i] = fixtureRecord{"com.example.record", syntax.RecordKey(fmt.Sprintf("r%04d", i)), data}
	}
	carData, _ := snapshotFixture(t, ref, did, signer, records)
	w := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if _, err := response.Write(carData); err != nil {
			t.Error(err)
		}
	}))
	m := w.manager
	m.retryAt = make(map[repoID]time.Time)
	m.completed = make(map[syntax.SpaceRef]bool)
	m.errors = make(map[string]string)
	stage, err := w.stageSnapshot(context.Background(), did, nil)
	require.NoError(t, err)
	defer stage.close()
	require.NoError(t, stage.file.Sync())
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
	require.NoError(t, err)
	runtime, err := archive.New(archive.Config{DataDir: m.opts.DataDir, Listener: listener, Upstream: source, MaxEventsPerBlock: 32, ShutdownTimeout: 5 * time.Second})
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	done := make(chan error, 1)
	go func() { done <- runtime.Run(ctx) }()
	defer func() {
		cancel()
		assert.NoError(t, runtime.Close())
		<-done
	}()
	var sink *archive.Sink
	select {
	case sink = <-sinks:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, runtime.WaitReady(ctx))
	require.NoError(t, m.receipt(sourceReceipt{Space: ref, Repo: did}))
	receipts, err := m.state.Scan([]byte("source/receipts/"))
	require.False(t, err != nil || len(receipts) != 1, "ordinary receipt was not journaled: %v rows=%d", err, len(receipts))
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
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("source admission waited for the verified Apply iterator")
		}
	}
	_, deleted, err := m.state.Get([]byte("source/deletedSpace/" + encoded(ref.String())))
	require.False(t, err != nil || !deleted, "accepted deletion flag was not durable before producer release: %v", err)
	response, err := testhttp.Client(t).Get("http://" + listener.Addr().String() + "/xrpc/network.bsky.jetstream.spaces.listSegments")
	require.NoError(t, err)
	_ = response.Body.Close()
	require.Equal(t, http.StatusServiceUnavailable, response.StatusCode, "accepted deletion did not close serving before producer release")
	release <- struct{}{}
	select {
	case err := <-applied:
		require.ErrorIs(t, err, archive.ErrDeletedScope, "expected runtime deletion suppression, got %v", err)
	case <-ctx.Done():
		t.Fatal("suppressed producer did not finish")
	}
	if head, err := w.head(did); err != nil || head != nil {
		t.Fatalf("suppressed source generation promoted its head: %v", err)
	}
	_, pending, err := m.state.Get(receipts[0].Key)
	require.False(t, err != nil || !pending, "suppressed source generation consumed its receipt: %v", err)
	// A producer whose source-generation maps lag durable runtime admission
	// must also suppress ErrDeletedScope, rather than report a local failure.
	stale := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if _, err := response.Write(carData); err != nil {
			t.Error(err)
		}
	}))
	stale.manager.state = m.state
	stale.manager.opts.DataDir = m.opts.DataDir
	if err := stale.refresh(ctx, sink, did, nil); err != nil {
		t.Fatalf("runtime rejection of a deleted source generation became fatal: %v", err)
	}
	require.NoError(t, m.drainReceipts(ctx, sink))
	remaining, err := m.state.Scan([]byte(spacePrefix(ref)))
	require.False(t, err != nil || len(remaining) != 0, "canonical deletion retained private source state: %v rows=%d", err, len(remaining))
	// Deleted generations and duplicate callbacks are successful suppression,
	// not fatal internal persistence errors or attempts to resurrect a worker.
	require.NoError(t, w.refresh(ctx, sink, did, nil))
	require.NoError(t, m.receipt(sourceReceipt{Space: ref, Repo: did}))
	response, err = testhttp.Client(t).Get("http://" + listener.Addr().String() + "/xrpc/network.bsky.jetstream.spaces.listSegments")
	require.NoError(t, err)
	_ = response.Body.Close()
	require.Equal(t, http.StatusOK, response.StatusCode, "canonical marker/purge did not restore serving after expected suppression")
}
