package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/spaces/lthash"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/space-sync/jetstream"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/bluesky-social/space-sync/jetstream/segment"
	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/require"
)

func legacyHeadJSON(t *testing.T, head repoHead) []byte {
	t.Helper()
	// These are the exact pre-cutover JSON field names and array encodings.
	value, err := json.Marshal(map[string]any{"author": head.Author, "rev": head.Rev, "hash": head.Hash, "lanes": head.Lanes, "epoch": head.Epoch})
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func seedLegacyMigrationHeads(t *testing.T, ctx context.Context, sink *archive.Sink, ref syntax.SpaceRef) ([]repoHead, [][]byte) {
	t.Helper()
	record, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "value": "preserved"})
	if err != nil {
		t.Fatal(err)
	}
	recordCID := fixtureCID(t, record, cid.DagCBOR)
	hash := lthash.New()
	hash.Add(indexElement("com.example.record/same", recordCID))
	heads := []repoHead{
		{Author: "did:web:migration-a.example", Rev: syntax.NewTIDFromInteger(100).String(), Hash: hash.Sum256(), Lanes: hash.Export(), Epoch: 7},
		{Author: "did:web:migration-b.example", Rev: syntax.NewTIDFromInteger(200).String(), Hash: hash.Sum256(), Lanes: hash.Export(), Epoch: 9},
	}
	sort.Slice(heads, func(i, j int) bool { return headIndexKey(ref, heads[i].Author) < headIndexKey(ref, heads[j].Author) })
	legacy := make([][]byte, len(heads))
	mutations := []archive.Mutation{{Key: []byte("source/catalogue/" + encoded(ref.String())), Value: []byte(ref.String())}}
	rows := make([]segment.Event, 0, len(heads))
	for i, head := range heads {
		legacy[i] = legacyHeadJSON(t, head)
		mutations = append(mutations,
			archive.Mutation{Key: []byte(repoPrefix(ref, head.Author) + "head"), Value: legacy[i]},
			archive.Mutation{Key: []byte(headIndexKey(ref, head.Author)), Value: []byte(head.Author)},
			archive.Mutation{Key: []byte(repoPrefix(ref, head.Author) + "index/com.example.record/same"), Value: recordCID.Bytes()},
		)
		rows = append(rows, segment.Event{Kind: segment.KindCreateResync, Space: ref.String(), DID: head.Author.String(), Collection: "com.example.record", Rkey: "same", Rev: head.Rev, WitnessedAt: time.Now().UnixMicro(), Payload: record})
	}
	if _, err := sink.Apply(ctx, events(rows...), mutations); err != nil {
		t.Fatal(err)
	}
	return heads, legacy
}

func assertMigrationReplay(t *testing.T, ctx context.Context, host string, want int) {
	t.Helper()
	client, err := jetstream.Subscribe(host, jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly(), jetstream.WithHTTPClient(DefaultHTTPClient(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	count := 0
	for batch, err := range client.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range batch.Events() {
			if event.Commit == nil || event.Commit.Collection != "com.example.record" || event.Commit.Rkey != "same" {
				t.Fatalf("migration invented or changed an event: %+v", event)
			}
			count++
		}
	}
	if count != want {
		t.Fatalf("migration changed retained archive records: got=%d want=%d", count, want)
	}
}

func TestRepoHeadMigrationResumesAnInterruptedDurableBatch(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "migration")
	dir := t.TempDir()
	m := &Manager{}
	_, sink, stop := launchWithdrawalRuntime(t, ctx, dir, nil, testSource{start: func(state *archive.State) error { m.state = state; return nil }, bootstrap: func(context.Context, *archive.Sink) error { return nil }})
	heads, _ := seedLegacyMigrationHeads(t, ctx, sink, ref)
	first := marshalRepoHead(heads[0])
	// This is the durable state at the exact crash boundary between batches.
	require.NoError(t, m.state.MigrateRepoHeads([]archive.Mutation{
		{Key: []byte(repoPrefix(ref, heads[0].Author) + "head"), Value: first},
		{Key: []byte(headMigrationProgressKey), Value: []byte(headIndexKey(ref, heads[0].Author))},
	}))
	stop()
	restarted := &Manager{}
	runtime, _, _ := launchWithdrawalRuntime(t, ctx, dir, nil, testSource{
		start:     func(state *archive.State) error { restarted.state = state; return restarted.migrateRepoHeads(ctx) },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	for _, head := range heads {
		raw, exists, err := restarted.state.Get([]byte(repoPrefix(ref, head.Author) + "head"))
		require.False(t, err != nil || !exists, "migration lost a head: %v", err)
		decoded, err := unmarshalRepoHead(raw)
		require.False(t, err != nil || decoded != head, "migration changed a verified head: %+v %v", decoded, err)
		require.False(t, head.Author == heads[0].Author && !bytes.Equal(raw, first), "resume rewrote the committed binary prefix")
	}
	if version, exists, err := restarted.state.Get([]byte(headMigrationVersionKey)); err != nil || !exists || string(version) != "1" {
		t.Fatalf("migration did not commit final version: %q %v", version, err)
	}
	if _, exists, err := restarted.state.Get([]byte(headMigrationProgressKey)); err != nil || exists {
		t.Fatalf("migration did not atomically retire progress: exists=%v err=%v", exists, err)
	}
	if err := restarted.migrateRepoHeads(ctx); err != nil {
		t.Fatalf("completed migration was not idempotent: %v", err)
	}
	assertMigrationReplay(t, ctx, "http://"+runtime.Addr(), len(heads))
}

func TestRepoHeadMigrationRejectsMalformedJSONWithoutPurgingOrAdvancing(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "invalid-migration")
	dir := t.TempDir()
	m := &Manager{}
	_, sink, stop := launchWithdrawalRuntime(t, ctx, dir, nil, testSource{start: func(state *archive.State) error { m.state = state; return nil }, bootstrap: func(context.Context, *archive.Sink) error { return nil }})
	heads, legacy := seedLegacyMigrationHeads(t, ctx, sink, ref)
	malformed := []byte(`{"author":`)
	badKey := []byte(repoPrefix(ref, heads[1].Author) + "head")
	if _, err := sink.Apply(ctx, events(), []archive.Mutation{{Key: badKey, Value: malformed}}); err != nil {
		t.Fatal(err)
	}
	stop()
	runtime, _, _ := launchWithdrawalRuntime(t, ctx, dir, nil, testSource{start: func(state *archive.State) error { m.state = state; return nil }, bootstrap: func(context.Context, *archive.Sink) error { return nil }})
	if err := m.migrateRepoHeads(ctx); err == nil || !isLocalFailure(err) || errors.Is(err, archive.ErrDeletedScope) {
		t.Fatalf("malformed persisted metadata was not a fatal local error: %v", err)
	}
	for i, head := range heads {
		raw, exists, err := m.state.Get([]byte(repoPrefix(ref, head.Author) + "head"))
		want := legacy[i]
		if i == 1 {
			want = malformed
		}
		require.False(t, err != nil || !exists || !bytes.Equal(raw, want), "failed batch modified an existing head: %v", err)
		if retained, err := m.state.HasAuthor(head.Author.String()); err != nil || !retained {
			t.Fatalf("migration purged retained author %s: %v", head.Author, err)
		}
	}
	for _, key := range []string{headMigrationProgressKey, headMigrationVersionKey} {
		if _, exists, err := m.state.Get([]byte(key)); err != nil || exists {
			t.Fatalf("failed migration advanced %s: %v", key, err)
		}
	}
	assertMigrationReplay(t, ctx, "http://"+runtime.Addr(), len(heads))
}
