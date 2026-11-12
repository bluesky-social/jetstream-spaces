package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/space-sync/jetstream"
)

func TestArchiveIdentitySurvivesRestartAndChangesWithStorage(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := newAuthorizationFixture(t, "com.example.board")
	f.repos[f.refs[0]].present = false
	dir := t.TempDir()
	manager, runtime, stop := startAuthorizationFixture(t, ctx, f, dir, "fixture-broker")
	status := authorizationStatus(t, ctx, runtime)
	if status.ArchiveId == nil || *status.ArchiveId == "" || len(status.Sources) != 1 || !status.Sources[0].Complete {
		t.Fatalf("missing archive identity or empty source completion: %+v", status)
	}
	archiveID, exists, err := manager.state.GetDurable([]byte("source/archiveId"))
	if err != nil || !exists || string(archiveID) != *status.ArchiveId {
		t.Fatalf("archive identity was exposed without persistence: exists=%v err=%v", exists, err)
	}
	client, err := jetstream.Subscribe("http://"+runtime.Addr(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly())
	if err != nil {
		t.Fatal(err)
	}
	for batch, err := range client.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if len(batch.Events()) != 0 {
			t.Fatalf("empty import invented archive events: rows=%d", len(batch.Events()))
		}
	}
	_ = client.Close()
	stop()
	_, runtime, stop = startAuthorizationFixture(t, ctx, f, dir, "fixture-broker")
	restarted := authorizationStatus(t, ctx, runtime)
	if restarted.ArchiveId == nil || *restarted.ArchiveId != *status.ArchiveId || !restarted.Sources[0].Complete {
		t.Fatal("restart did not retain archive identity and complete the empty import")
	}
	stop()
	_, replacement, _ := startAuthorizationFixture(t, ctx, f, t.TempDir(), "fixture-broker")
	if replacementID := authorizationStatus(t, ctx, replacement).ArchiveId; replacementID == nil || *replacementID == *status.ArchiveId {
		t.Fatal("a replacement archive reused the previous archive identity")
	}
}

func TestSourceCompletionRejectsWithdrawnWorker(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newAuthorizationFixture(t, "com.example.board")
	public, err := f.authorityKey.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	f.directory.Insert(identity.Identity{DID: "did:web:authority.example", Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: f.server.URL}}, Keys: map[string]identity.VerificationMethod{"atproto": {Type: "Multikey", PublicKeyMultibase: public.Multibase()}}})
	manager, runtime, _ := startAuthorizationFixture(t, ctx, f, t.TempDir(), "fixture-broker")
	if !authorizationStatus(t, ctx, runtime).Sources[0].Complete {
		t.Fatal("initial source did not complete")
	}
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
	manager.finishSpace(ctx, ref, oldWorker)
	if source := authorizationStatus(t, ctx, runtime).Sources[0]; source.Complete {
		t.Fatalf("re-enrollment inherited the withdrawn worker's import: %+v", source)
	}
	if err := manager.reconcile(ctx, relaySink(manager)); err != nil {
		t.Fatal(err)
	}
	if !authorizationStatus(t, ctx, runtime).Sources[0].Complete {
		t.Fatal("re-enrolled source did not complete")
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
	if source := authorizationStatus(t, ctx, runtime).Sources[0]; !source.Complete {
		t.Fatalf("deleted space did not complete: %+v", source)
	}
}
