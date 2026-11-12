package archive

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/space-sync/internal/testhttp"
	"github.com/bluesky-social/space-sync/jetstream/internal/endpoint"
	"github.com/bluesky-social/space-sync/jetstream/internal/ingest"
	"github.com/bluesky-social/space-sync/jetstream/internal/lifecycle"
	"github.com/bluesky-social/space-sync/jetstream/segment"
	"github.com/coder/websocket"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/gt"
	"github.com/stretchr/testify/require"
)

type runtimeUpstream struct {
	start     func(context.Context, *State) error
	bootstrap func(context.Context, *Sink) error
	catchUp   func(context.Context, *Sink) error
	sinks     chan *Sink
}

func (u *runtimeUpstream) Start(ctx context.Context, s *State) error {
	if u.start != nil {
		return u.start(ctx, s)
	}
	return nil
}
func (u *runtimeUpstream) Bootstrap(ctx context.Context, s *Sink) error {
	if u.bootstrap != nil {
		return u.bootstrap(ctx, s)
	}
	return nil
}
func (u *runtimeUpstream) CatchUp(ctx context.Context, s *Sink) error {
	if u.catchUp != nil {
		return u.catchUp(ctx, s)
	}
	return nil
}
func (u *runtimeUpstream) Run(ctx context.Context, s *Sink) error {
	select {
	case u.sinks <- s:
	case <-ctx.Done():
		return ctx.Err()
	}
	<-ctx.Done()
	return ctx.Err()
}
func (u *runtimeUpstream) Close() error { return nil }

func launchRuntime(t *testing.T, cfg Config) (*Runtime, *Sink, func()) {
	t.Helper()
	u := cfg.Upstream.(*runtimeUpstream)
	if u.sinks == nil {
		u.sinks = make(chan *Sink, 1)
	}
	r, err := New(cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	stop := func() { cancel(); require.NoError(t, r.Close()); require.NoError(t, <-done) }
	stopped := false
	t.Cleanup(func() {
		if !stopped {
			stop()
		}
	})
	var sink *Sink
	select {
	case sink = <-u.sinks:
	case err := <-done:
		cancel()
		_ = r.Close()
		stopped = true
		t.Fatalf("runtime exited before ready: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("runtime did not publish a steady source writer")
	}
	require.NoError(t, r.WaitReady(context.Background()))
	return r, sink, func() {
		if !stopped {
			stop()
			stopped = true
		}
	}
}

func ledgerRows(t *testing.T, dir string) []segment.Event {
	t.Helper()
	files, err := ingest.SegmentFiles(filepath.Join(dir, "segments"))
	require.NoError(t, err)
	var out []segment.Event
	copyRows := func(rows []segment.Event) error {
		for _, ev := range rows {
			ev.Payload = append([]byte(nil), ev.Payload...)
			out = append(out, ev)
		}
		return nil
	}
	for _, file := range files {
		r, err := segment.Open(segment.ReaderConfig{Path: file.Path})
		if errors.Is(err, segment.ErrActiveSegment) {
			require.NoError(t, segment.WalkActive(file.Path, copyRows))
			continue
		}
		require.NoError(t, err)
		for i := range r.Blocks() {
			rows, err := r.DecodeBlock(i)
			require.NoError(t, err)
			require.NoError(t, copyRows(rows))
		}
		require.NoError(t, r.Close())
	}
	return out
}

func stagePayload(t *testing.T, dir, space, did string) string {
	t.Helper()
	directory, err := StagingAuthorDirectory(dir, space, did)
	require.NoError(t, err)
	path := filepath.Join(directory, "in-progress.car")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte("private staged payload"), 0o600))
	return path
}

func TestBootstrapJournalCatchUpAndPersistedSteadyRecovery(t *testing.T) {
	dir := t.TempDir()
	receipt := []byte(string(spacePrefix("space:a")) + "receipt/1")
	var order []string
	u := &runtimeUpstream{}
	u.start = func(ctx context.Context, state *State) error {
		order = append(order, "start")
		return state.Journal([]Mutation{{Key: receipt, Value: []byte("signed-hint")}})
	}
	u.bootstrap = func(ctx context.Context, s *Sink) error {
		order = append(order, "bootstrap")
		_, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1), testRecord("space:b", "did:plc:a", 2)), []Mutation{{Key: testHead("space:a", "did:plc:a"), Value: []byte("head1")}, {Key: testHead("space:b", "did:plc:a"), Value: []byte("head1")}})
		return err
	}
	u.catchUp = func(ctx context.Context, s *Sink) error {
		order = append(order, "catchup")
		_, found, err := s.State().Get(receipt)
		if err != nil || !found {
			return err
		}
		ev := testRecord("space:a", "did:plc:a", 3)
		ev.Kind = segment.KindUpdate
		_, err = s.Apply(ctx, testRows(ev), []Mutation{{Key: testHead("space:a", "did:plc:a"), Value: []byte("head2")}, {Key: receipt, Delete: true}})
		// CatchUp is also a startup recovery fence in persisted steady state.
		u.catchUp = nil
		return err
	}
	r, s, stop := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: u, MaxEventsPerBlock: 2})
	require.NotEmpty(t, r.Addr())
	require.Equal(t, []string{"start", "bootstrap", "catchup"}, order)
	phase, err := lifecycle.ReadPhase(s.coordinator.state.store)
	require.NoError(t, err)
	require.Equal(t, lifecycle.PhaseSteadyState, phase)
	rows := ledgerRows(t, dir)
	var material []segment.Event
	for _, ev := range rows {
		if ev.Kind.IsMaterialization() {
			material = append(material, ev)
		}
	}
	require.Len(t, material, 2, "initial compaction follows the journal fence")
	require.Equal(t, "space:b", material[0].Space)
	require.Equal(t, "space:a", material[1].Space)
	require.Greater(t, material[1].Seq, material[0].Seq)
	_, found, err := s.State().Get(receipt)
	require.NoError(t, err)
	require.False(t, found)
	stop()
	resumed := &runtimeUpstream{bootstrap: func(context.Context, *Sink) error { return errors.New("steady recovery must not bootstrap again") }}
	_, s2, stop2 := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: resumed})
	head, found, err := s2.State().Get(testHead("space:a", "did:plc:a"))
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "head2", string(head))
	stop2()
}

func TestSpacePurgeRemovesPayloadMetadataHotLogAndSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	u := &runtimeUpstream{bootstrap: func(ctx context.Context, s *Sink) error {
		_, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1), testRecord("space:b", "did:plc:a", 2), testRecord("space:a", "did:plc:b", 3)), []Mutation{{Key: testHead("space:a", "did:plc:a"), Value: []byte("a")}, {Key: testHead("space:b", "did:plc:a"), Value: []byte("b")}, {Key: testHead("space:a", "did:plc:b"), Value: []byte("c")}})
		return err
	}}
	_, s, stop := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: u, MaxEventsPerBlock: 2})
	removed := stagePayload(t, dir, "space:a", "did:plc:a")
	retained := stagePayload(t, dir, "space:b", "did:plc:a")
	require.NoError(t, s.State().Journal([]Mutation{{Key: []byte(string(spacePrefix("space:a")) + "receipt/pending"), Value: []byte("signed private receipt")}}))
	_, metaErr := s.Apply(context.Background(), nil, []Mutation{{Key: []byte("source/catalogue/" + encodePart("space:a")), Value: []byte("space:a")}, {Key: []byte("source/catalogue/" + encodePart("space:b")), Value: []byte("space:b")}})
	require.NoError(t, metaErr)
	_, metaErr = s.Apply(context.Background(), nil, []Mutation{{Key: []byte("source/knownSpace/" + encodePart("space:a")), Value: []byte("1")}, {Key: []byte("source/knownSpace/" + encodePart("space:b")), Value: []byte("1")}})
	require.NoError(t, metaErr)
	pointer := []byte("source/receipts/" + encodePart("space:a") + "/" + encodePart("did:plc:a") + "/pending")
	privateReceipt := []byte(string(spacePrefix("space:a")) + "repo/" + encodePart("did:plc:a") + "/receipt/pending")
	require.NoError(t, s.State().Journal([]Mutation{{Key: privateReceipt, Value: []byte("signed author receipt")}, {Key: pointer, Value: privateReceipt}}))
	payload, err := segment.MarshalScope(segment.ScopeData{Operation: "spaceDeleted", Cause: "authority"})
	require.NoError(t, err)
	markerSeq, err := s.Apply(context.Background(), testRows(segment.Event{Kind: segment.KindScope, Space: "space:a", WitnessedAt: 10, Payload: payload}), nil)
	require.NoError(t, err)
	require.NoError(t, s.PurgeSpace(context.Background(), "space:a"), "explicit purge is idempotent after the durability hook's purge")
	rows := ledgerRows(t, dir)
	for _, ev := range rows {
		if ev.Space == "space:a" {
			require.Equal(t, segment.KindScope, ev.Kind)
			require.Equal(t, markerSeq, ev.Seq)
		}
	}
	var kept []segment.Event
	for _, ev := range rows {
		if ev.Kind.IsMaterialization() {
			kept = append(kept, ev)
		}
	}
	require.Len(t, kept, 1)
	require.Equal(t, "space:b", kept[0].Space)
	meta, err := s.State().Scan(spacePrefix("space:a"))
	require.NoError(t, err)
	require.Empty(t, meta)
	_, catalogued, err := s.State().Get([]byte("source/catalogue/" + encodePart("space:a")))
	require.NoError(t, err)
	require.False(t, catalogued)
	_, catalogued, err = s.State().Get([]byte("source/catalogue/" + encodePart("space:b")))
	require.NoError(t, err)
	require.True(t, catalogued)
	_, known, err := s.State().Get([]byte("source/knownSpace/" + encodePart("space:a")))
	require.NoError(t, err)
	require.False(t, known)
	_, known, err = s.State().Get([]byte("source/knownSpace/" + encodePart("space:b")))
	require.NoError(t, err)
	require.True(t, known)
	_, queued, err := s.State().Get(pointer)
	require.NoError(t, err)
	require.False(t, queued)
	require.ErrorIs(t, s.State().Journal([]Mutation{{Key: pointer, Value: privateReceipt}}), ErrDeletedScope)
	_, err = os.Stat(removed)
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(retained)
	require.NoError(t, err)
	require.Equal(t, s.writer.ReadLog().TipSeq(), s.writer.ReadLog().FloorSeq(), "hot payload and encoded memos are evicted after readers drain")
	_, err = s.Apply(context.Background(), testRows(testRecord("space:a", "did:plc:a", 4)), nil)
	require.ErrorIs(t, err, ErrDeletedScope)
	stop()
	resumed := &runtimeUpstream{start: func(ctx context.Context, state *State) error {
		_, found, err := state.Get([]byte("source/deletedSpace/" + encodePart("space:a")))
		if err != nil {
			return err
		}
		if !found {
			return errors.New("space deletion was not recovered before source Start")
		}
		return nil
	}}
	_, s2, stop2 := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: resumed})
	_, err = s2.Apply(context.Background(), testRows(testRecord("space:a", "did:plc:a", 5)), nil)
	require.ErrorIs(t, err, ErrDeletedScope)
	stop2()
}

func TestAccountDeletionPurgesEveryPrivateNamespaceButNotOtherAuthors(t *testing.T) {
	dir := t.TempDir()
	u := &runtimeUpstream{bootstrap: func(ctx context.Context, s *Sink) error {
		_, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1), testRecord("space:b", "did:plc:a", 2), testRecord("space:a", "did:plc:b", 3)), []Mutation{{Key: testHead("space:a", "did:plc:a"), Value: []byte("a")}, {Key: testHead("space:b", "did:plc:a"), Value: []byte("b")}, {Key: testHead("space:a", "did:plc:b"), Value: []byte("c")}})
		return err
	}}
	_, s, stop := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: u})
	a := stagePayload(t, dir, "space:a", "did:plc:a")
	b := stagePayload(t, dir, "space:b", "did:plc:a")
	other := stagePayload(t, dir, "space:a", "did:plc:b")
	account := func(status string) segment.Event {
		payload, err := (&comatproto.SyncSubscribeRepos_Account{DID: "did:plc:a", Active: false, Status: gt.Some(status)}).MarshalCBOR()
		require.NoError(t, err)
		return segment.Event{DID: "did:plc:a", Kind: segment.KindAccount, Payload: payload, WitnessedAt: 20}
	}
	_, err := s.Apply(context.Background(), testRows(account("suspended")), nil)
	require.NoError(t, err)
	_, found, err := s.State().Get(testHead("space:a", "did:plc:a"))
	require.NoError(t, err)
	require.True(t, found)
	receipt := []byte("source/account/receipt/00000000000000000001/" + encodePart("did:plc:a"))
	require.NoError(t, s.State().Journal([]Mutation{{Key: receipt, Value: []byte("accepted real account event")}, {Key: []byte("source/account/status/" + encodePart("did:plc:a")), Value: []byte("suspended")}}))
	_, err = s.Apply(context.Background(), nil, []Mutation{{Key: []byte(string(spacePrefix("space:a")) + "heads/" + encodePart("did:plc:a")), Value: []byte("did:plc:a")}, {Key: []byte(string(spacePrefix("space:b")) + "heads/" + encodePart("did:plc:a")), Value: []byte("did:plc:a")}, {Key: []byte(string(spacePrefix("space:a")) + "heads/" + encodePart("did:plc:b")), Value: []byte("did:plc:b")}})
	require.NoError(t, err)
	for _, author := range []string{"did:plc:a", "did:plc:b"} {
		payloadKey := []byte(string(spacePrefix("space:a")) + "repo/" + encodePart(author) + "/receipt/private")
		pointerKey := []byte("source/receipts/" + encodePart("space:a") + "/" + encodePart(author) + "/private")
		require.NoError(t, s.State().Journal([]Mutation{{Key: payloadKey, Value: []byte("signed-hint")}, {Key: pointerKey, Value: payloadKey}}))
	}
	// Authenticated work can exist in a space with no materialized author data.
	// Its author-location index must still make the payload reachable by purge.
	unpublished := []byte(string(spacePrefix("space:c")) + "repo/" + encodePart("did:plc:a") + "/receipt/private")
	unpublishedPointer := []byte("source/receipts/" + encodePart("space:c") + "/" + encodePart("did:plc:a") + "/private")
	require.NoError(t, s.State().Journal([]Mutation{{Key: unpublished, Value: []byte("signed unpublished repair")}, {Key: unpublishedPointer, Value: unpublished}}))
	_, err = s.Apply(context.Background(), testRows(account("deleted")), nil)
	require.NoError(t, err)
	for _, space := range []string{"space:a", "space:b"} {
		_, found, err := s.State().Get(testHead(space, "did:plc:a"))
		require.NoError(t, err)
		require.False(t, found)
	}
	_, found, err = s.State().Get(testHead("space:a", "did:plc:b"))
	require.NoError(t, err)
	require.True(t, found)
	_, found, err = s.State().Get(receipt)
	require.NoError(t, err)
	require.False(t, found)
	for _, space := range []string{"space:a", "space:b"} {
		_, found, err := s.State().Get([]byte(string(spacePrefix(space)) + "heads/" + encodePart("did:plc:a")))
		require.NoError(t, err)
		require.False(t, found)
	}
	_, found, err = s.State().Get([]byte(string(spacePrefix("space:a")) + "heads/" + encodePart("did:plc:b")))
	require.NoError(t, err)
	require.True(t, found)
	_, found, err = s.State().Get([]byte("source/receipts/" + encodePart("space:a") + "/" + encodePart("did:plc:a") + "/private"))
	require.NoError(t, err)
	require.False(t, found)
	_, found, err = s.State().Get([]byte("source/receipts/" + encodePart("space:a") + "/" + encodePart("did:plc:b") + "/private"))
	require.NoError(t, err)
	require.True(t, found)
	for _, key := range [][]byte{unpublished, unpublishedPointer} {
		_, found, err := s.State().Get(key)
		require.NoError(t, err)
		require.False(t, found, "account purge retained unpublished authenticated payload")
	}
	for _, path := range []string{a, b} {
		_, err := os.Stat(path)
		require.True(t, os.IsNotExist(err))
	}
	_, err = os.Stat(other)
	require.NoError(t, err)
	var material []segment.Event
	var publicAccounts int
	for _, ev := range ledgerRows(t, dir) {
		if ev.Kind.IsMaterialization() {
			material = append(material, ev)
		}
		if ev.Kind == segment.KindAccount && ev.Space == "" {
			publicAccounts++
		}
	}
	require.Len(t, material, 1)
	require.Equal(t, "did:plc:b", material[0].DID)
	require.Equal(t, 2, publicAccounts, "original unscoped account history remains intact")
	_, err = s.Apply(context.Background(), testRows(testRecord("space:b", "did:plc:a", 4)), nil)
	require.ErrorIs(t, err, ErrDeletedScope)
	stop()
}

func TestSourceStartRunsAfterListenerIsServing(t *testing.T) {
	t.Parallel()

	u := &runtimeUpstream{sinks: make(chan *Sink, 1)}
	var r *Runtime
	u.start = func(ctx context.Context, state *State) error {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+r.Addr()+"/source-ingress", nil)
		if err != nil {
			return err
		}
		response, err := testhttp.Client(t).Do(request)
		if err != nil {
			return err
		}
		defer func() { _ = response.Body.Close() }()
		if response.StatusCode != http.StatusNoContent {
			return errors.New("notification listener is not available at source Start")
		}
		return nil
	}
	var err error
	r, err = New(Config{DataDir: t.TempDir(), Addr: "127.0.0.1:0", Upstream: u, Routes: []Route{{Pattern: "GET /source-ingress", Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })}}})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	select {
	case <-u.sinks:
	case err := <-done:
		t.Fatalf("runtime source start: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("source did not start")
	}
	cancel()
	require.NoError(t, r.Close())
	require.NoError(t, <-done)
}

func TestRecoveredDurableDeletionCompletesPurgeBeforeSourceStart(t *testing.T) {
	dir := t.TempDir()
	u := &runtimeUpstream{bootstrap: func(ctx context.Context, s *Sink) error {
		_, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1), testRecord("space:b", "did:plc:a", 2)), []Mutation{{Key: testHead("space:a", "did:plc:a"), Value: []byte("a")}, {Key: testHead("space:b", "did:plc:a"), Value: []byte("b")}})
		return err
	}}
	_, _, stop := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: u})
	stop()
	staged := stagePayload(t, dir, "space:a", "did:plc:a")
	firstPath := filepath.Join(dir, "segments", ingest.SegmentFilename(0))
	reader, err := segment.Open(segment.ReaderConfig{Path: firstPath})
	require.NoError(t, err)
	before := reader.Header()
	require.NoError(t, reader.Close())
	// This is the real writer's block-fsync / source-batch crash window: a
	// canonical scope marker exists durably, but no completed Sink transaction
	// could stage its purge intent, admission flag or source journal consumption.
	raw, st := directSink(t, dir, nil)
	payload, err := segment.MarshalScope(segment.ScopeData{Operation: "spaceDeleted", Cause: "authority"})
	require.NoError(t, err)
	marker := segment.Event{Kind: segment.KindScope, Space: "space:a", WitnessedAt: 30, Payload: payload}
	require.NoError(t, raw.writer.Append(context.Background(), &marker))
	require.NoError(t, raw.writer.Flush(context.Background()))
	_, found, err := getOwned(st, []byte("archive/purge/space/"+encodePart("space:a")))
	require.NoError(t, err)
	require.False(t, found)
	require.NoError(t, raw.writer.Close())
	require.NoError(t, st.Close())
	resumed := &runtimeUpstream{start: func(ctx context.Context, state *State) error {
		_, found, err := state.Get([]byte("source/deletedSpace/" + encodePart("space:a")))
		if err != nil {
			return err
		}
		if !found {
			return errors.New("source Start preceded deletion recovery")
		}
		rows, err := state.Scan(spacePrefix("space:a"))
		if err != nil {
			return err
		}
		if len(rows) != 0 {
			return errors.New("scoped source metadata survived recovery")
		}
		if _, err := os.Stat(staged); !os.IsNotExist(err) {
			return errors.New("private staged payload survived recovery")
		}
		return nil
	}}
	_, s, stop2 := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: resumed})
	for _, ev := range ledgerRows(t, dir) {
		if ev.Space == "space:a" {
			require.Equal(t, segment.KindScope, ev.Kind)
			require.Equal(t, marker.Seq, ev.Seq)
		}
	}
	reader, err = segment.Open(segment.ReaderConfig{Path: firstPath})
	require.NoError(t, err)
	after := reader.Header()
	require.NoError(t, reader.Close())
	require.Equal(t, before.MinSeq, after.MinSeq)
	require.Equal(t, before.MaxSeq, after.MaxSeq)
	require.Equal(t, before.BlockCount, after.BlockCount, "privacy rewrite preserves historical topology")
	_, err = s.Apply(context.Background(), testRows(testRecord("space:a", "did:plc:a", 4)), nil)
	require.ErrorIs(t, err, ErrDeletedScope)
	stop2()
}

func TestPersistedMergingResumesJournalFenceWithoutRebootstrapping(t *testing.T) {
	dir := t.TempDir()
	receipt := []byte(string(spacePrefix("space:a")) + "receipt/fence")
	failure := errors.New("crash before journal catch-up completed")
	u := &runtimeUpstream{
		start: func(ctx context.Context, state *State) error {
			return state.Journal([]Mutation{{Key: receipt, Value: []byte("signed-hint")}})
		},
		bootstrap: func(ctx context.Context, s *Sink) error {
			_, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1)), []Mutation{{Key: testHead("space:a", "did:plc:a"), Value: []byte("before")}})
			return err
		},
		catchUp: func(context.Context, *Sink) error { return failure },
	}
	r, err := New(Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: u})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	require.ErrorIs(t, r.Run(ctx), failure)
	require.NoError(t, r.Close())
	raw, st := directSink(t, dir, nil)
	phase, err := lifecycle.ReadPhase(st)
	require.NoError(t, err)
	require.Equal(t, lifecycle.PhaseMerging, phase)
	_, found, err := raw.State().Get(receipt)
	require.NoError(t, err)
	require.True(t, found)
	value, found, err := raw.State().Get(testHead("space:a", "did:plc:a"))
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "before", string(value))
	require.NoError(t, raw.writer.Close())
	require.NoError(t, st.Close())
	resumed := &runtimeUpstream{bootstrap: func(context.Context, *Sink) error {
		return errors.New("completed bootstrap ran again during merging recovery")
	}}
	resumed.catchUp = func(ctx context.Context, s *Sink) error {
		resumed.catchUp = nil
		ev := testRecord("space:a", "did:plc:a", 2)
		ev.Kind = segment.KindUpdate
		_, err := s.Apply(ctx, testRows(ev), []Mutation{{Key: testHead("space:a", "did:plc:a"), Value: []byte("after")}, {Key: receipt, Delete: true}})
		return err
	}
	_, s, stop := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: resumed})
	value, found, err = s.State().Get(testHead("space:a", "did:plc:a"))
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "after", string(value))
	_, found, err = s.State().Get(receipt)
	require.NoError(t, err)
	require.False(t, found)
	rows := ledgerRows(t, dir)
	require.Len(t, rows, 1)
	require.Equal(t, segment.KindUpdate, rows[0].Kind)
	stop()
}

func TestAcceptedDeletionJournalClosesServingUntilEveryMarkerPurges(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	u := &runtimeUpstream{bootstrap: func(ctx context.Context, s *Sink) error {
		_, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1), testRecord("space:b", "did:plc:a", 2), testRecord("space:c", "did:plc:b", 3)), nil)
		return err
	}}
	r, s, stop := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: u})
	require.True(t, s.coordinator.gate.Ready())
	require.NoError(t, s.State().Journal([]Mutation{{Key: []byte("source/deletedSpace/" + encodePart("space:a")), Value: []byte("1")}, {Key: []byte("source/deletedSpace/" + encodePart("space:b")), Value: []byte("1")}}))
	require.False(t, s.coordinator.gate.Ready(), "acknowledged authority deletion stops payload serving before slow source work")
	for _, space := range []string{"space:a", "space:b"} {
		_, found, err := getOwned(s.coordinator.state.store, []byte("archive/fence/space/"+encodePart(space)))
		require.NoError(t, err)
		require.False(t, found, "receipt intent must not fabricate an applied sequence")
		_, found, err = getOwned(s.coordinator.state.store, (pendingDeletion{"space", space}).key())
		require.NoError(t, err)
		require.True(t, found)
		_, err = s.Apply(context.Background(), testRows(testRecord(space, "did:plc:a", 4)), nil)
		require.ErrorIs(t, err, ErrDeletedScope)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+r.Addr()+"/xrpc/network.bsky.jetstream.spaces.listSegments?protocolVersion=2", nil)
	require.NoError(t, err)
	response, err := testhttp.Client(t).Do(req)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
	payload, err := segment.MarshalScope(segment.ScopeData{Operation: "spaceDeleted", Cause: "authority"})
	require.NoError(t, err)
	_, err = s.Apply(context.Background(), testRows(segment.Event{Kind: segment.KindScope, Space: "space:a", WitnessedAt: 20, Payload: payload}), nil)
	require.NoError(t, err)
	require.False(t, s.coordinator.gate.Ready(), "another accepted deletion still lacks its canonical marker")
	stop()
	resumed := &runtimeUpstream{start: func(ctx context.Context, state *State) error {
		if state.coordinator.gate.Ready() {
			return errors.New("restart exposed pending accepted deletion")
		}
		_, found, err := state.Get([]byte("source/deletedSpace/" + encodePart("space:b")))
		if err != nil {
			return err
		}
		if !found {
			return errors.New("accepted receipt flag was lost")
		}
		return nil
	}}
	resumed.catchUp = func(ctx context.Context, s *Sink) error {
		resumed.catchUp = nil
		_, err := s.Apply(ctx, testRows(segment.Event{Kind: segment.KindScope, Space: "space:b", WitnessedAt: 30, Payload: payload}), nil)
		return err
	}
	_, s2, stop2 := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: resumed})
	require.True(t, s2.coordinator.gate.Ready())
	for _, space := range []string{"space:a", "space:b"} {
		_, found, err := getOwned(s2.coordinator.state.store, (pendingDeletion{"space", space}).key())
		require.NoError(t, err)
		require.False(t, found)
	}
	var material []segment.Event
	for _, ev := range ledgerRows(t, dir) {
		if ev.Kind.IsMaterialization() {
			material = append(material, ev)
		}
	}
	require.Len(t, material, 1)
	require.Equal(t, "space:c", material[0].Space)
	stop2()
}

func TestAcceptedAccountFlagGatesWithoutInventingAccountEvent(t *testing.T) {
	dir := t.TempDir()
	u := &runtimeUpstream{bootstrap: func(ctx context.Context, s *Sink) error {
		_, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1)), nil)
		return err
	}}
	_, s, stop := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: u})
	require.NoError(t, s.State().Journal([]Mutation{{Key: []byte("source/deletedAccount/" + encodePart("did:plc:a")), Value: []byte("1")}}))
	require.False(t, s.coordinator.gate.Ready())
	for _, ev := range ledgerRows(t, dir) {
		require.NotEqual(t, segment.KindAccount, ev.Kind, "confirmation receipt is not an archive event")
	}
	_, err := s.Apply(context.Background(), testRows(testRecord("space:b", "did:plc:a", 2)), nil)
	require.ErrorIs(t, err, ErrDeletedScope)
	payload, err := (&comatproto.SyncSubscribeRepos_Account{DID: "did:plc:a", Active: false, Status: gt.Some("deleted")}).MarshalCBOR()
	require.NoError(t, err)
	_, err = s.Apply(context.Background(), testRows(segment.Event{Kind: segment.KindAccount, DID: "did:plc:a", WitnessedAt: 20, Payload: payload}), nil)
	require.NoError(t, err)
	require.True(t, s.coordinator.gate.Ready())
	_, found, err := getOwned(s.coordinator.state.store, (pendingDeletion{"account", "did:plc:a"}).key())
	require.NoError(t, err)
	require.False(t, found)
	stop()
}

func TestReceiptAdmissionInterruptsStreamWithoutPoisoningCanonicalPurge(t *testing.T) {
	t.Parallel()

	for _, scope := range []string{"space", "account"} {
		for _, resume := range []string{"row", "eof"} {
			t.Run(scope+"/"+resume, func(t *testing.T) {
				dir := t.TempDir()
				u := &runtimeUpstream{bootstrap: func(ctx context.Context, s *Sink) error {
					_, err := s.Apply(ctx, testRows(testRecord("", "did:plc:a", 1), testRecord("space:b", "did:plc:a", 2), testRecord("space:b", "did:plc:b", 3)), nil)
					return err
				}}
				r, s, stop := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: u, MaxEventsPerBlock: 32})
				receipt := []byte(string(spacePrefix("space:a")) + "repo/" + encodePart("did:plc:a") + "/receipt/verified")
				head := testHead("space:a", "did:plc:a")
				index := []byte(string(spacePrefix("space:a")) + "repo/" + encodePart("did:plc:a") + "/index/record")
				require.NoError(t, s.State().Journal([]Mutation{{Key: receipt, Value: []byte("signed-refresh")}}))
				paused := make(chan struct{})
				release := make(chan struct{})
				defer close(release)
				applied := make(chan error, 1)
				go func() {
					_, err := s.Apply(context.Background(), func(yield func(segment.Event, error) bool) {
						for range 4097 {
							if !yield(testRecord("space:a", "did:plc:a", 4), nil) {
								return
							}
						}
						close(paused)
						<-release
						if resume == "row" {
							yield(testRecord("space:a", "did:plc:a", 5), nil)
						}
					}, []Mutation{{Key: head, Value: []byte("must-not-promote")}, {Key: index, Value: []byte("must-not-promote")}, {Key: receipt, Delete: true}})
					applied <- err
				}()
				select {
				case <-paused:
				case <-time.After(15 * time.Second):
					t.Fatal("verified iterator never reached its explicit pause")
				}
				// Neither journal operation can depend on clean EOF or producer progress.
				ordinary := []byte("source/hint/concurrent")
				journaled := make(chan error, 1)
				go func() { journaled <- s.State().Journal([]Mutation{{Key: ordinary, Value: []byte("ordinary-hint")}}) }()
				select {
				case err := <-journaled:
					require.NoError(t, err)
				case <-time.After(15 * time.Second):
					t.Fatal("ordinary receipt journal waited for streamed Apply")
				}
				deletion := pendingDeletion{"space", "space:a"}
				flag := []byte("source/deletedSpace/" + encodePart("space:a"))
				marker := segment.Event{Kind: segment.KindScope, Space: "space:a", WitnessedAt: 20}
				var err error
				if scope == "account" {
					deletion = pendingDeletion{"account", "did:plc:a"}
					flag = []byte("source/deletedAccount/" + encodePart("did:plc:a"))
					marker = segment.Event{Kind: segment.KindAccount, DID: "did:plc:a", WitnessedAt: 20}
					marker.Payload, err = (&comatproto.SyncSubscribeRepos_Account{DID: "did:plc:a", Active: false, Status: gt.Some("deleted")}).MarshalCBOR()
				} else {
					marker.Payload, err = segment.MarshalScope(segment.ScopeData{Operation: "spaceDeleted", Cause: "authenticatedAuthority"})
				}
				require.NoError(t, err)
				go func() { journaled <- s.State().Journal([]Mutation{{Key: flag, Value: []byte("1")}}) }()
				select {
				case err := <-journaled:
					require.NoError(t, err)
				case <-time.After(15 * time.Second):
					t.Fatal("accepted deletion waited for streamed Apply")
				}
				require.False(t, s.coordinator.gate.Ready(), "serving closes while the iterator is still blocked")
				_, found, err := getOwned(s.State().store, deletion.key())
				require.NoError(t, err)
				require.True(t, found, "deletion intent is already synced, not merely queued")
				req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+r.Addr()+"/xrpc/network.bsky.jetstream.spaces.listSegments?protocolVersion=2", nil)
				require.NoError(t, err)
				response, err := testhttp.Client(t).Do(req)
				require.NoError(t, err)
				require.NoError(t, response.Body.Close())
				require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
				select {
				case err := <-applied:
					t.Fatalf("stream completed before release: %v", err)
				default:
				}
				nextSeq := s.writer.NextSeq()
				release <- struct{}{}
				select {
				case err := <-applied:
					require.ErrorIs(t, err, ErrDeletedScope)
				case <-time.After(15 * time.Second):
					t.Fatal("suppressed stream did not finish after release")
				}
				require.Equal(t, nextSeq, s.writer.NextSeq(), "no later private row is appended after accepted deletion")
				require.Nil(t, s.coordinator.fatal)
				require.Empty(t, s.coordinator.pending)
				for _, key := range [][]byte{head, index} {
					_, found, err := s.State().Get(key)
					require.NoError(t, err)
					require.False(t, found, "suppression cannot promote a head or index")
				}
				_, found, err = s.State().Get(receipt)
				require.NoError(t, err)
				require.True(t, found, "suppression cannot consume the repair receipt")
				if resume == "row" {
					// Stop with the partial rows and accepted intent but no canonical
					// marker. Startup must keep admission closed until CatchUp purges.
					stop()
					resumed := &runtimeUpstream{start: func(ctx context.Context, state *State) error {
						if state.coordinator.gate.Ready() {
							return errors.New("restart exposed accepted deletion before canonical purge")
						}
						for _, key := range [][]byte{head, index} {
							if _, found, err := state.Get(key); err != nil {
								return err
							} else if found {
								return errors.New("restart promoted a suppressed source generation")
							}
						}
						if _, found, err := state.Get(receipt); err != nil {
							return err
						} else if !found {
							return errors.New("restart lost the unconsumed repair receipt")
						}
						return nil
					}}
					resumed.catchUp = func(ctx context.Context, sink *Sink) error {
						resumed.catchUp = nil
						_, err := sink.Apply(ctx, testRows(marker), nil)
						return err
					}
					_, s, stop = launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: resumed})
				} else {
					_, err = s.Apply(context.Background(), testRows(marker), nil)
					require.NoError(t, err, "expected suppression must not poison the canonical writer")
				}
				require.True(t, s.coordinator.gate.Ready())
				_, found, err = getOwned(s.State().store, deletion.key())
				require.NoError(t, err)
				require.False(t, found)
				_, found, err = s.State().Get(receipt)
				require.NoError(t, err)
				require.False(t, found, "canonical physical purge removes the suppressed source material")
				checkHistory := func() {
					var material []segment.Event
					for _, ev := range ledgerRows(t, dir) {
						if ev.Kind.IsMaterialization() {
							require.NotEqual(t, "space:a", ev.Space, "partial private rows must be physically gone")
							if scope == "account" {
								require.NotEqual(t, "did:plc:a", ev.DID)
							}
							material = append(material, ev)
						}
					}
					if scope == "account" {
						require.Len(t, material, 1)
					} else {
						require.Len(t, material, 3, "space deletion retains unrelated scoped and public author history")
					}
				}
				checkHistory()
				stop()
				_, restarted, stopRestarted := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: &runtimeUpstream{}})
				_, found, err = restarted.State().Get(flag)
				require.NoError(t, err)
				require.True(t, found)
				_, err = restarted.Apply(context.Background(), testRows(testRecord("space:a", "did:plc:a", 6)), nil)
				require.ErrorIs(t, err, ErrDeletedScope)
				_, found, err = restarted.State().Get(ordinary)
				require.NoError(t, err)
				require.True(t, found, "ordinary receipt durability survives purge and restart")
				checkHistory()
				stopRestarted()
			})
		}
	}
}

func TestSpacesRuntimeRouteFamily(t *testing.T) {
	t.Parallel()
	r, _, _ := launchRuntime(t, Config{DataDir: t.TempDir(), Addr: "127.0.0.1:0", Upstream: &runtimeUpstream{}})
	base := "http://" + r.Addr()
	get := func(path string) *http.Response {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+path, nil)
		require.NoError(t, err)
		resp, err := testhttp.Client(t).Do(req)
		require.NoError(t, err)
		return resp
	}
	for _, method := range []endpoint.Method{
		endpoint.SubscribeEvents, endpoint.PlanSnapshot, endpoint.ListSegments,
		endpoint.GetSegment, endpoint.GetBlock, endpoint.GetZstdDictionary,
	} {
		verb := http.MethodGet
		if method == endpoint.PlanSnapshot {
			verb = http.MethodPost
		}
		req, err := http.NewRequestWithContext(t.Context(), verb, base+endpoint.Public.Path(method), nil)
		require.NoError(t, err)
		resp, err := testhttp.Client(t).Do(req)
		require.NoError(t, err)
		require.Contains(t, []int{http.StatusNotFound, http.StatusNotImplemented}, resp.StatusCode, req.URL.Path)
		require.NoError(t, resp.Body.Close())
	}
	for _, path := range []string{
		"/subscribe",
		"/xrpc/network.bsky.jetstream.getCapabilities",
		"/xrpc/network.bsky.jetstream.spaces.getCapabilities",
		"/xrpc/network.bsky.jetstream.getImportStatus",
		"/xrpc/network.bsky.jetstream.spaces.getImportStatus",
	} {
		resp := get(path)
		require.Contains(t, []int{http.StatusNotFound, http.StatusNotImplemented}, resp.StatusCode, path)
		require.NoError(t, resp.Body.Close())
	}
	for _, ns := range []string{"network.bsky.jetstream", "network.bsky.jetstream.spaces"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/xrpc/"+ns+".importTimestamps", nil)
		require.NoError(t, err)
		resp, err := testhttp.Client(t).Do(req)
		require.NoError(t, err)
		require.Contains(t, []int{http.StatusNotFound, http.StatusNotImplemented}, resp.StatusCode)
		require.NoError(t, resp.Body.Close())
	}
	resp := get(endpoint.Spaces.Path(endpoint.ListSegments) + "?protocolVersion=2")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.NoError(t, resp.Body.Close())
	legacyVersion := get(endpoint.Spaces.Path(endpoint.SubscribeEvents) + "?protocolVersion=1")
	require.Equal(t, http.StatusBadRequest, legacyVersion.StatusCode)
	require.NoError(t, legacyVersion.Body.Close())

	// Same-origin browser subscriptions still work; cross-origin upgrades remain forbidden.
	stream := "ws://" + r.Addr() + endpoint.Spaces.Path(endpoint.SubscribeEvents) + "?protocolVersion=2"
	conn, upgraded, err := websocket.Dial(t.Context(), stream, &websocket.DialOptions{HTTPHeader: http.Header{"Origin": {base}}})
	if upgraded != nil && upgraded.Body != nil {
		defer func() { _ = upgraded.Body.Close() }()
	}
	require.NoError(t, err)
	require.NoError(t, conn.CloseNow())
	conn, denied, err := websocket.Dial(t.Context(), stream, &websocket.DialOptions{HTTPHeader: http.Header{"Origin": {"https://unrelated.example"}}})
	require.Error(t, err)
	require.Nil(t, conn)
	require.NotNil(t, denied)
	require.Equal(t, http.StatusForbidden, denied.StatusCode)
	require.NoError(t, denied.Body.Close())
}
