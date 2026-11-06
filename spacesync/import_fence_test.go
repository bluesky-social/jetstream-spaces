package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream"
	"github.com/bluesky-social/jetstream/archive"
	spacesyncapi "github.com/bluesky-social/space-sync/api/spacesync"
)

func importedSource(t *testing.T, status spacesyncapi.JetstreamSpacesGetStatus_Output) spacesyncapi.JetstreamSpacesGetStatus_Source {
	t.Helper()
	if status.ArchiveId == nil || *status.ArchiveId == "" || len(status.Sources) != 1 {
		t.Fatalf("missing archive/import status: %+v", status)
	}
	source := status.Sources[0]
	if !source.Complete || source.InitialImportToken == nil || *source.InitialImportToken == "" || source.InitialImportThrough == nil {
		t.Fatalf("missing successful current-state import: %+v", source)
	}
	return source
}

func TestInitialImportEmptyFenceIsDurableStableAndRuntimeScoped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := newAuthorizationFixture(t, "com.example.board")
	ref := f.refs[0]
	f.repos[ref].present = false
	dir := t.TempDir()
	manager, runtime, stop := startAuthorizationFixture(t, ctx, f, dir, "fixture-broker")
	status := authorizationStatus(t, ctx, runtime)
	first := importedSource(t, status)
	if *first.InitialImportThrough != "0" {
		t.Fatalf("empty archive did not certify the valid zero cursor: %+v", first)
	}
	archiveID, exists, err := manager.state.GetDurable([]byte("source/archiveId"))
	if err != nil || !exists || string(archiveID) != *status.ArchiveId {
		t.Fatalf("archive identity was exposed without persistence: exists=%v err=%v", exists, err)
	}
	key := []byte(spacePrefix(ref) + "complete")
	completion, exists, err := manager.state.GetDurable(key)
	if err != nil || !exists {
		t.Fatalf("import was exposed before its completion was durable: exists=%v err=%v", exists, err)
	}
	client, err := jetstream.Subscribe("http://"+runtime.Addr(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly())
	if err != nil {
		t.Fatal(err)
	}
	for batch, err := range client.Events(ctx) {
		if err != nil || len(batch.Events()) != 0 {
			t.Fatalf("empty import invented archive events: rows=%d err=%v", len(batch.Events()), err)
		}
	}
	_ = client.Close()
	// A genuine subsequent writer import advances the archive, but must not
	// move the generation's first successful empty-space fence.
	f.mu.Lock()
	f.repos[ref].present = true
	f.mu.Unlock()
	if err := manager.reconcile(ctx, relaySink(manager)); err != nil {
		t.Fatal(err)
	}
	next := importedSource(t, authorizationStatus(t, ctx, runtime))
	if *next.InitialImportThrough != *first.InitialImportThrough || *next.InitialImportToken != *first.InitialImportToken {
		t.Fatalf("maintenance moved the first import fence: first=%+v next=%+v", first, next)
	}
	if calls, _, _ := f.counts(); calls == 0 {
		t.Fatal("maintenance did not actually import the newly present writer")
	}
	stop()
	manager, runtime, stop = startAuthorizationFixture(t, ctx, f, dir, "fixture-broker")
	restartedStatus := authorizationStatus(t, ctx, runtime)
	restarted := importedSource(t, restartedStatus)
	if *restartedStatus.ArchiveId != *status.ArchiveId || *restarted.InitialImportToken == *first.InitialImportToken {
		t.Fatal("restart did not retain archive identity and re-establish a fresh import generation")
	}
	reestablished, exists, err := manager.state.GetDurable(key)
	if err != nil || !exists || bytes.Equal(reestablished, completion) {
		t.Fatalf("restart reused old completion metadata: exists=%v err=%v", exists, err)
	}
	stop()
	_, replacement, _ := startAuthorizationFixture(t, ctx, f, t.TempDir(), "fixture-broker")
	if replacementID := authorizationStatus(t, ctx, replacement).ArchiveId; replacementID == nil || *replacementID == *status.ArchiveId {
		t.Fatal("a replacement archive reused the previous archive identity")
	}
}

// Use the existing source lifecycle seam to keep automatic maintenance out of
// admission/failure races. Authentication, inventory, verified snapshots,
// source state, Apply, Flush and status HTTP are all production paths.
func importFenceRuntime(t *testing.T, ctx context.Context, f *authorizationFixture) (*Manager, *archive.Runtime, *archive.Sink, *worker) {
	t.Helper()
	root, err := url.Parse(f.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	authorization, err := testHTTPAuthorizationSource(root, "fixture-broker")
	if err != nil {
		t.Fatal(err)
	}
	manager, err := New(Options{PublicOrigin: "https://host.example", Authorization: authorization, Directory: f.directory, Client: spaces.NewClient(spaces.ClientOptions{Directory: f.directory, HTTPClient: DefaultHTTPClient(true)}), App: testAppCaller{root: f.server.URL}, PublicJetstreamURL: f.server.URL, DataDir: t.TempDir(), AllowLoopback: true})
	if err != nil {
		t.Fatal(err)
	}
	manager.ctx = ctx
	runtime, sink, _ := launchWithdrawalRuntime(t, ctx, manager.opts.DataDir, append(manager.Routes(), manager.PublicRoutes()...), testSource{
		start:     func(state *archive.State) error { manager.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
		close:     manager.Close,
	}, func(cfg *archive.Config) {
		cfg.DurabilityInterval = time.Hour
		cfg.MaxEventsPerBlock = 4096
	})
	manager.sink = sink
	_, cat, err := manager.refreshCatalogue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	w := manager.ensureWorker(f.refs[0])
	if err := manager.selectSpace(ctx, sink, w.ref, w); err != nil {
		t.Fatal(err)
	}
	if err := w.reconcile(ctx, sink); err != nil {
		t.Fatal(err)
	}
	if cat.revision == "" {
		t.Fatal("fixture did not establish a catalogue generation")
	}
	return manager, runtime, sink, w
}

func TestInitialImportWithheldUntilFreshCompletionIsDurable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := newAuthorizationFixture(t, "com.example.board")
	f.repos[f.refs[0]].present = false
	manager, runtime, sink, w := importFenceRuntime(t, ctx, f)
	// Reproduce old durable completion metadata with the same catalogue
	// revision. It cannot substitute for this runtime/enrollment's mutation.
	key := []byte(spacePrefix(w.ref) + "complete")
	old := []byte(manager.catalogue.revision)
	if _, err := sink.Apply(ctx, events(), []archive.Mutation{{Key: key, Value: old}}); err != nil {
		t.Fatal(err)
	}
	if err := sink.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	failed, stop := context.WithCancel(ctx)
	stop()
	if err := manager.finishSpace(failed, sink, w.ref, w, manager.catalogue.revision); !errors.Is(err, context.Canceled) {
		t.Fatalf("failed completion was bypassed using old metadata: %v", err)
	}
	assertUnimported := func() {
		t.Helper()
		source := authorizationStatus(t, ctx, runtime).Sources[0]
		if source.Complete || source.InitialImportToken != nil || source.InitialImportThrough != nil {
			t.Fatalf("uncommitted completion published import coverage: %+v", source)
		}
	}
	assertUnimported()
	manager.apply.Lock()
	var release sync.Once
	t.Cleanup(func() { release.Do(manager.apply.Unlock) })
	done := make(chan error, 1)
	go func() { done <- manager.finishSpace(ctx, sink, w.ref, w, manager.catalogue.revision) }()
	assertUnimported()
	if durable, exists, err := manager.state.GetDurable(key); err != nil || !exists || !bytes.Equal(durable, old) {
		t.Fatalf("generation-lock pause changed durable completion: exists=%v err=%v", exists, err)
	}
	release.Do(manager.apply.Unlock)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	source := authorizationStatus(t, ctx, runtime).Sources[0]
	if !source.Complete || source.InitialImportToken == nil || source.InitialImportThrough == nil || *source.InitialImportThrough != "0" {
		t.Fatalf("durable empty import did not publish its fence: %+v", source)
	}
	if durable, exists, err := manager.state.GetDurable(key); err != nil || !exists || bytes.Equal(durable, old) {
		t.Fatalf("completion returned without flushing a fresh durable mutation: exists=%v err=%v", exists, err)
	}
}

func TestInitialImportFlushFailureDoesNotPublishCoverage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := newAuthorizationFixture(t, "com.example.board")
	manager, runtime, sink, w := importFenceRuntime(t, ctx, f)
	// The verified snapshot is genuinely admitted but not flushed. Moving its
	// open segment directory makes the forced drain fail after admission; no
	// replacement Sink or producer-side durability hook is involved.
	if _, exists, err := manager.state.GetDurable([]byte(repoPrefix(w.ref, f.repos[w.ref].did) + "head")); err != nil || exists {
		t.Fatalf("fixture snapshot was not pending: durable=%v err=%v", exists, err)
	}
	segments := filepath.Join(manager.opts.DataDir, "segments")
	unavailable := segments + ".unavailable"
	if err := os.Rename(segments, unavailable); err != nil {
		t.Fatal(err)
	}
	err := manager.finishSpace(ctx, sink, w.ref, w, manager.catalogue.revision)
	if restoreErr := os.Rename(unavailable, segments); restoreErr != nil {
		t.Fatal(restoreErr)
	}
	if err == nil {
		t.Fatal("completion succeeded without the required durability drain")
	}
	source := authorizationStatus(t, ctx, runtime).Sources[0]
	if source.Complete || source.InitialImportToken != nil || source.InitialImportThrough != nil {
		t.Fatalf("failed Flush published historical import coverage: %+v", source)
	}
}

func TestInitialImportInvalidatesOnReenrollmentAndDeletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newAuthorizationFixture(t, "com.example.board")
	public, err := f.authorityKey.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	f.directory.Insert(identity.Identity{DID: "did:web:authority.example", Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: f.server.URL}}, Keys: map[string]identity.VerificationMethod{"atproto": {Type: "Multikey", PublicKeyMultibase: public.Multibase()}}})
	manager, runtime, _ := startAuthorizationFixture(t, ctx, f, t.TempDir(), "fixture-broker")
	first := importedSource(t, authorizationStatus(t, ctx, runtime))
	ref := f.refs[0]
	manager.mu.Lock()
	oldWorker := manager.workers[ref]
	manager.mu.Unlock()
	f.mu.Lock()
	f.refs = nil
	f.mu.Unlock()
	if err := manager.reconcile(ctx, relaySink(manager)); err != nil {
		t.Fatal(err)
	}
	if status := authorizationStatus(t, ctx, runtime); len(status.Sources) != 0 || oldWorker.ctx.Err() == nil {
		t.Fatal("withdrawal retained the old source generation")
	}
	f.mu.Lock()
	f.refs = []syntax.SpaceRef{ref}
	f.mu.Unlock()
	if _, _, err := manager.refreshCatalogue(ctx); err != nil {
		t.Fatal(err)
	}
	if err := manager.finishSpace(ctx, relaySink(manager), ref, oldWorker, manager.catalogue.revision); err != nil {
		t.Fatal(err)
	}
	if source := authorizationStatus(t, ctx, runtime).Sources[0]; source.Complete || source.InitialImportToken != nil || source.InitialImportThrough != nil {
		t.Fatalf("re-enrollment inherited the withdrawn worker's import: %+v", source)
	}
	if err := manager.reconcile(ctx, relaySink(manager)); err != nil {
		t.Fatal(err)
	}
	reenrolled := importedSource(t, authorizationStatus(t, ctx, runtime))
	if *reenrolled.InitialImportToken == *first.InitialImportToken {
		t.Fatal("re-enrollment reused the old import generation")
	}
	method := syntax.NSID("com.atproto.space.notifySpaceDeleted")
	token, err := auth.SignServiceAuth(ref.SpaceAuthority(), manager.notification.service, time.Minute, &method, f.authorityKey)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(map[string]string{"space": ref.String()})
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+runtime.Addr()+"/xrpc/"+method.String(), bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	response, err := DefaultHTTPClient(true).Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("authenticated deletion failed: HTTP %d", response.StatusCode)
	}
	if source := authorizationStatus(t, ctx, runtime).Sources[0]; source.InitialImportToken != nil || source.InitialImportThrough != nil {
		t.Fatalf("deleted space retained a historical import proof: %+v", source)
	}
}
