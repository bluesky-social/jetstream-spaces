package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/spaces/lthash"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream"
	"github.com/bluesky-social/jetstream/archive"
	spacesyncapi "github.com/bluesky-social/space-sync/api/spacesync"
	"github.com/ipfs/go-cid"
)

func relayStatus(t *testing.T, ctx context.Context, runtime *archive.Runtime, done func(spacesyncapi.JetstreamSpacesGetStatus_Output) bool) spacesyncapi.JetstreamSpacesGetStatus_Output {
	t.Helper()
	for {
		status := authorizationStatus(t, ctx, runtime)
		if done(status) {
			return status
		}
		select {
		case <-ctx.Done():
			t.Fatalf("relay-only status not reached: %+v", status)
		case <-time.After(time.Millisecond):
		}
	}
}

func relaySink(m *Manager) *archive.Sink {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sink
}

func (f *authorizationFixture) counts() (repoCalls, listCalls, registrations int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, calls := range f.listCalls {
		listCalls += calls
	}
	return f.repoCalls, listCalls, f.registrations
}

// Relay-only readiness needs only the catalogue, receiver and account feed:
// existing writers are never downloaded, every space still registers, and
// completion reports registration rather than historical coverage.
func TestRelayOnlyBootRegistersEverySpaceWithoutBackfill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := newAuthorizationFixture(t, "com.example.board", "org.unrelated.community", "com.example.stopped")
	f.relayOnly = true
	stopped := f.refs[2]
	f.providerFailures = map[syntax.SpaceRef]string{stopped: "NoEligibleGrant"}
	manager, runtime, _ := startAuthorizationFixture(t, ctx, f, t.TempDir(), "fixture-broker")
	if repoCalls, listCalls, _ := f.counts(); repoCalls != 0 || listCalls != 0 {
		t.Fatalf("relay-only readiness downloaded or inventoried writers: repo=%d list=%d", repoCalls, listCalls)
	}
	status := relayStatus(t, ctx, runtime, func(status spacesyncapi.JetstreamSpacesGetStatus_Output) bool {
		if len(status.Sources) != 3 {
			return false
		}
		for _, source := range status.Sources {
			want := "authorized"
			if source.Space == stopped.String() {
				want = "noEligibleGrant"
			}
			if source.Authorization == nil || *source.Authorization != want {
				return false
			}
		}
		return status.CompletedSpaces == 2
	})
	if status.KnownSpaces != 3 {
		t.Fatalf("catalogue spaces miscounted: %+v", status)
	}
	for _, source := range status.Sources {
		if source.Complete != (source.Space != stopped.String()) {
			t.Fatalf("relay-only completion does not mean registration: %+v", source)
		}
		if source.InitialImportThrough != nil || source.InitialImportToken != nil {
			t.Fatalf("relay-only registration claimed historical import: %+v", source)
		}
	}
	if repoCalls, listCalls, registrations := f.counts(); repoCalls != 0 || listCalls != 0 || registrations != 2 {
		t.Fatalf("relay-only background work: repo=%d list=%d registrations=%d", repoCalls, listCalls, registrations)
	}
	// A real reconcile keeps registrations current but neither inventories nor
	// snapshots spaces without heads.
	if err := manager.reconcile(ctx, relaySink(manager)); err != nil {
		t.Fatal(err)
	}
	if repoCalls, listCalls, registrations := f.counts(); repoCalls != 0 || listCalls != 0 || registrations != 2 {
		t.Fatalf("relay-only reconcile crawled head-less spaces: repo=%d list=%d registrations=%d", repoCalls, listCalls, registrations)
	}
	if status := authorizationStatus(t, ctx, runtime); status.CompletedSpaces != 2 {
		t.Fatalf("reconcile changed relay-only completion: %+v", status)
	} else {
		for _, source := range status.Sources {
			if source.InitialImportThrough != nil || source.InitialImportToken != nil {
				t.Fatalf("relay-only reconcile claimed historical import: %+v", source)
			}
		}
	}
	for _, ref := range f.refs {
		if head, err := manager.loadHead(ref, f.repos[ref].did); err != nil || head != nil {
			t.Fatalf("relay-only snapshotted an un-notified writer: head=%+v err=%v", head, err)
		}
	}
}

func relayEvents(t *testing.T, ctx context.Context, runtime *archive.Runtime, after uint64, done func([]jetstream.Event) bool) []jetstream.Event {
	t.Helper()
	client, err := jetstream.Subscribe("http://"+runtime.Addr(), jetstream.WithSpaces(), jetstream.WithAfterSeq(after), jetstream.WithBatchSize(1))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	var seen []jetstream.Event
	for batch, err := range client.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, batch.Events()...)
		if done(seen) {
			return seen
		}
	}
	t.Fatalf("relay-only events not observed: %+v", seen)
	return nil
}

// A writer's first authenticated notifyWrite yields a verified snapshot (#sync
// plus current records); later notifyWrites relay ordinary verified ops.
// Reconcile then inventories only the headed space and still never snapshots
// a head-less writer.
func TestRelayOnlyNotifiedWriterSnapshotsThenRelaysOps(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := newAuthorizationFixture(t, "com.example.board")
	f.relayOnly = true
	authorityPublic, err := f.authorityKey.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	f.directory.Insert(identity.Identity{DID: "did:web:authority.example", Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: f.server.URL}}, Keys: map[string]identity.VerificationMethod{"atproto": {Type: "Multikey", PublicKeyMultibase: authorityPublic.Multibase()}}})
	ref := f.refs[0]
	repo := f.repos[ref]
	manager, runtime, _ := startAuthorizationFixture(t, ctx, f, t.TempDir(), "fixture-broker")
	relayStatus(t, ctx, runtime, func(status spacesyncapi.JetstreamSpacesGetStatus_Output) bool { return status.CompletedSpaces == 1 })
	if repoCalls, _, _ := f.counts(); repoCalls != 0 {
		t.Fatalf("relay-only downloaded before any notification: %d", repoCalls)
	}

	controlPlaneWrite(t, ctx, manager, runtime.Addr(), ref, repo.did, f.authorityKey, repo.rev, repo.record)
	var syncs int
	var last uint64
	relayEvents(t, ctx, runtime, 0, func(seen []jetstream.Event) bool {
		syncs = 0
		record := false
		for _, event := range seen {
			last = event.Seq
			if event.Space != ref.String() || event.DID != repo.did.String() {
				continue
			}
			if event.Sync != nil && event.Sync.Rev == repo.rev {
				syncs++
			}
			if event.Commit != nil && event.Commit.Rkey == "same" && event.Commit.Rev == repo.rev && bytes.Equal(event.Commit.RecordCBOR, repo.record) {
				record = true
			}
		}
		return syncs == 1 && record
	})
	if repoCalls, _, _ := f.counts(); repoCalls != 1 {
		t.Fatalf("first notified write was not one verified snapshot: repo calls=%d", repoCalls)
	}

	value := map[string]any{"$type": repo.collection, "value": int64(2)}
	second, err := atdata.MarshalCBOR(value)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	secondCID := fixtureCID(t, second, cid.DagCBOR)
	rev2 := syntax.NewTIDFromInteger(2345)
	digest := lthash.New()
	digest.Add(indexElement(repo.collection+"/same", fixtureCID(t, repo.record, cid.DagCBOR)))
	digest.Add(indexElement(repo.collection+"/second", secondCID))
	commit, err := spaces.NewCommit(digest.Sum256(), rev2, ref, repo.did)
	if err != nil {
		t.Fatal(err)
	}
	// getRepo must stay consistent with listRepos after the fixture advances:
	// a retried refresh may legitimately fall back from the oplog to a snapshot.
	car, _ := snapshotFixtureAt(t, ref, repo.did, repo.key, []fixtureRecord{
		{collection: syntax.NSID(repo.collection), rkey: "same", data: repo.record},
		{collection: syntax.NSID(repo.collection), rkey: "second", data: second},
	}, rev2)
	f.mu.Lock()
	f.repoOps[ref] = map[string]any{"ops": []any{map[string]any{"rev": rev2.String(), "collection": repo.collection, "rkey": "second", "cid": secondCID.String(), "prev": nil, "value": json.RawMessage(raw)}}, "commit": commit}
	repo.car, repo.rev, repo.hash = car, rev2.String(), digest.Sum256()
	f.mu.Unlock()
	controlPlaneWrite(t, ctx, manager, runtime.Addr(), ref, repo.did, f.authorityKey, rev2.String(), second)
	relayEvents(t, ctx, runtime, last, func(seen []jetstream.Event) bool {
		for _, event := range seen {
			if event.Sync != nil {
				t.Fatalf("later notified write re-snapshotted the writer: %+v", event)
			}
			if event.Commit != nil && event.Space == ref.String() && event.DID == repo.did.String() && event.Commit.Rkey == "second" && event.Commit.Rev == rev2.String() && event.Commit.Operation == "create" && bytes.Equal(event.Commit.RecordCBOR, second) {
				return true
			}
		}
		return false
	})
	// Stream rows can arrive before Apply publishes the source head. Finish the
	// notification before testing reconciliation of an unchanged writer.
	if err := manager.drainReceipts(ctx, relaySink(manager)); err != nil {
		t.Fatal(err)
	}
	if repoCalls, _, _ := f.counts(); repoCalls != 2 {
		t.Fatalf("later notified write was not one oplog read: repo calls=%d", repoCalls)
	}

	stranger := syntax.DID("did:web:stranger.example")
	f.mu.Lock()
	f.extraRepos[ref] = []atproto.SpaceListRepos_Repo{{Did: stranger.String(), RepoRev: rev2.String(), SpaceRev: rev2.String(), Data: repo.hash[:]}}
	f.mu.Unlock()
	if err := manager.reconcile(ctx, relaySink(manager)); err != nil {
		t.Fatal(err)
	}
	repoCalls, listCalls, _ := f.counts()
	if listCalls == 0 || repoCalls != 2 {
		t.Fatalf("relay-only reconcile of a headed space: list=%d repo=%d", listCalls, repoCalls)
	}
	if head, err := manager.loadHead(ref, stranger); err != nil || head != nil {
		t.Fatalf("relay-only reconcile snapshotted a head-less writer: head=%+v err=%v", head, err)
	}
	if head, err := manager.loadHead(ref, repo.did); err != nil || head == nil || head.Rev != rev2.String() {
		t.Fatalf("relayed op did not advance the writer head: head=%+v err=%v", head, err)
	}
}
