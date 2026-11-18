package archive

import (
	"context"
	"errors"
	"io"
	"iter"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/jetstreamd"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/store"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/stretchr/testify/require"
)

func testRows(events ...segment.Event) iter.Seq2[segment.Event, error] {
	return func(yield func(segment.Event, error) bool) {
		for _, ev := range events {
			if !yield(ev, nil) {
				return
			}
		}
	}
}
func testRecord(space, did string, value byte) segment.Event {
	return segment.Event{Kind: segment.KindCreate, Space: space, DID: did, Collection: "app.example.record", Rkey: "same", Rev: "rev1", WitnessedAt: 1, Payload: []byte{0xa1, 0x61, 0x76, value}}
}
func testHead(space, did string) []byte {
	return []byte(string(spacePrefix(space)) + "repo/" + encodePart(did) + "/head")
}

func directSink(t *testing.T, dir string, fault store.FaultInjector) (*Sink, *store.Store) {
	t.Helper()
	st, err := store.Open(dir, nil, store.WithFaultInjector(fault))
	require.NoError(t, err)
	c := &coordinator{gate: jetstreamd.NewServingGate(), dataDir: dir, spaces: make(map[string]uint64), accounts: make(map[string]uint64)}
	c.state = &State{store: st, coordinator: c}
	w, err := ingest.Open(ingest.Config{DataDir: dir, SegmentsDir: filepath.Join(dir, "segments"), Store: st, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), FormatVersion: segment.FormatVersion2, ReserveClientVisibleSeqs: true})
	require.NoError(t, err)
	s := &Sink{coordinator: c, writer: w}
	c.sink = s
	w.SetDurableBatchHook(c.onDurableBatch)
	return s, st
}

func TestStreamingApplyStagesImmutableMetadataAfterCleanEOF(t *testing.T) {
	s, st := directSink(t, t.TempDir(), nil)
	defer func() { _ = st.Close() }()
	defer func() { _ = s.writer.Close() }()
	head := testHead("space:a", "did:plc:a")
	value := []byte("verified-head")
	mutation := []Mutation{{Key: head, Value: value}}
	_, err := s.Apply(context.Background(), func(yield func(segment.Event, error) bool) {
		if !yield(testRecord("space:a", "did:plc:a", 1), nil) {
			return
		}
		copy(value, []byte("changed-value"))
		copy(head, []byte("source/unrelated"))
	}, mutation)
	require.NoError(t, err)
	stored, found, err := s.State().Get(testHead("space:a", "did:plc:a"))
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "verified-head", string(stored))
	_, err = s.Apply(context.Background(), nil, []Mutation{{Key: testHead("space:empty", "did:plc:empty"), Value: []byte("empty-head")}})
	require.NoError(t, err, "no-row source completion is admitted like a streamed one")
	_, found, err = s.State().Get(testHead("space:empty", "did:plc:empty"))
	require.NoError(t, err)
	require.True(t, found)
	require.NoError(t, s.writer.DrainDurability(context.Background()))
	for key, want := range map[string]string{string(testHead("space:a", "did:plc:a")): "verified-head", string(testHead("space:empty", "did:plc:empty")): "empty-head"} {
		stored, found, err := s.State().GetDurable([]byte(key))
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, want, string(stored), "durable metadata keeps the admitted copy")
	}
}

func TestPartialStreamNeverPromotesAppliedHead(t *testing.T) {
	s, st := directSink(t, t.TempDir(), nil)
	defer func() { _ = st.Close() }()
	defer func() { _ = s.writer.Close() }()
	head := testHead("space:a", "did:plc:a")
	_, err := s.Apply(context.Background(), func(yield func(segment.Event, error) bool) {
		if !yield(testRecord("space:a", "did:plc:a", 1), nil) {
			return
		}
		yield(segment.Event{}, io.ErrUnexpectedEOF)
	}, []Mutation{{Key: head, Value: []byte("must-not-promote")}})
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, found, err := s.State().Get(head)
	require.NoError(t, err)
	require.False(t, found)
	require.Empty(t, s.coordinator.pending)
	_, err = s.Apply(context.Background(), nil, []Mutation{{Key: head, Value: []byte("still-invalid")}})
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.False(t, s.coordinator.gate.Ready())
}

type failAppliedHead struct {
	enabled bool
	key     []byte
}

func (f *failAppliedHead) BeforeWrite(op store.WriteOp, keys [][]byte) error {
	if !f.enabled || op != store.WriteOpBatchCommit {
		return nil
	}
	for _, key := range keys {
		if string(key) == string(f.key) {
			return errors.New("injected crash after segment fsync before source metadata sync")
		}
	}
	return nil
}

func TestCrashAfterSegmentFsyncDoesNotInventSourceHeadOnRestart(t *testing.T) {
	dir := t.TempDir()
	head := testHead("space:a", "did:plc:a")
	fault := &failAppliedHead{enabled: true, key: head}
	s, st := directSink(t, dir, fault)
	s.coordinator.durabilityInterval = 10 * time.Millisecond
	receipt := []byte(string(spacePrefix("space:a")) + "receipt/0001")
	require.NoError(t, s.State().Journal([]Mutation{{Key: receipt, Value: []byte("authenticated-notification")}}))
	seq, err := s.Apply(context.Background(), testRows(testRecord("space:a", "did:plc:a", 1)), []Mutation{{Key: head, Value: []byte("verified-head")}, {Key: receipt, Delete: true}})
	require.NoError(t, err, "admission does not wait for the metadata commit")
	require.Equal(t, uint64(1), seq)
	// The periodic drain fsyncs the block, then fails the metadata commit.
	fatal := func() error {
		s.coordinator.applyMu.Lock()
		defer s.coordinator.applyMu.Unlock()
		return s.coordinator.fatal
	}
	require.Eventually(t, func() bool { return fatal() != nil }, 15*time.Second, 5*time.Millisecond)
	require.ErrorContains(t, fatal(), "injected crash")
	_, err = s.Apply(context.Background(), nil, nil)
	require.ErrorContains(t, err, "injected crash", "a failed drain stops later admissions")
	_, found, err := s.State().GetDurable(head)
	require.NoError(t, err)
	require.False(t, found)
	_, found, err = s.State().GetDurable(receipt)
	require.NoError(t, err)
	require.True(t, found, "receipt remains available for repair/replay")
	require.Len(t, s.coordinator.pending, 1, "failed metadata commit cannot retire pending group")
	// Closing with the persistent fault cannot sneak a source checkpoint into
	// the DB. The segment is already fsynced; process-memory pending state dies.
	require.Error(t, s.writer.Close())
	require.NoError(t, st.Close())
	restarted, reopened := directSink(t, dir, nil)
	defer func() { _ = reopened.Close() }()
	defer func() { _ = restarted.writer.Close() }()
	require.NoError(t, restarted.recover(context.Background()))
	_, found, err = restarted.State().Get(head)
	require.NoError(t, err)
	require.False(t, found, "recovery reconciles ledger sequence, never an absent source head")
	_, found, err = restarted.State().Get(receipt)
	require.NoError(t, err)
	require.True(t, found)
	require.Greater(t, restarted.writer.NextSeq(), seq)
	var durable []segment.Event
	require.NoError(t, segment.WalkActive(filepath.Join(dir, "segments", ingest.SegmentFilename(0)), func(rows []segment.Event) error { durable = append(durable, rows...); return nil }))
	require.Len(t, durable, 1)
	require.Equal(t, seq, durable[0].Seq)
	require.Equal(t, "space:a", durable[0].Space)
}

func TestReceiptJournalCannotPublishRepoHead(t *testing.T) {
	s, st := directSink(t, t.TempDir(), nil)
	defer func() { _ = st.Close() }()
	defer func() { _ = s.writer.Close() }()
	err := s.State().Journal([]Mutation{{Key: testHead("space:a", "did:plc:a"), Value: []byte("not-backed-by-data")}})
	require.ErrorContains(t, err, "Sink.Apply")
	_, found, err := s.State().Get(testHead("space:a", "did:plc:a"))
	require.NoError(t, err)
	require.False(t, found)
	_, _, err = s.State().Get([]byte("seq/next"))
	require.Error(t, err, "source cannot mutate engine keyspace")
	err = s.State().Journal([]Mutation{{Key: []byte("source/account/appliedCursor"), Value: []byte("1")}})
	require.ErrorContains(t, err, "Sink.Apply")
	require.NoError(t, s.State().Journal([]Mutation{{Key: []byte("source/account/receivedCursor"), Value: []byte("1")}}))
	_, found, err = s.State().Get([]byte("source/account/appliedCursor"))
	require.NoError(t, err)
	require.False(t, found)
	_, err = s.Apply(context.Background(), nil, []Mutation{{Key: []byte("source/account/appliedCursor"), Value: []byte("1")}})
	require.NoError(t, err)
	for _, key := range [][]byte{[]byte("source/catalogue/" + encodePart("space:a")), []byte(string(spacePrefix("space:a")) + "heads/" + encodePart("did:plc:a"))} {
		require.ErrorContains(t, s.State().Journal([]Mutation{{Key: key, Value: []byte("unapplied")}}), "Sink.Apply")
	}
}

func TestStagingIDsAreBoundedForFullProtocolIdentities(t *testing.T) {
	space := strings.Repeat("s", 8192)
	did := strings.Repeat("d", 2048)
	require.Len(t, StagingSpaceID(space), 64)
	require.Len(t, StagingAuthorID(did), 64)
	require.NotEqual(t, StagingSpaceID(space), StagingSpaceID(space+"x"))
	require.Equal(t, StagingAuthorID(did), StagingAuthorID(did))
}

func TestUncommittedScopedResetInvalidatesOnlyThatRepo(t *testing.T) {
	for _, kind := range []segment.Kind{segment.KindScope, segment.KindSync} {
		t.Run(string(rune('0'+kind)), func(t *testing.T) {
			dir := t.TempDir()
			s, st := directSink(t, dir, nil)
			var mutations []Mutation
			for _, identity := range [][2]string{{"space:a", "did:plc:a"}, {"space:b", "did:plc:a"}, {"space:a", "did:plc:b"}} {
				space, did := identity[0], identity[1]
				mutations = append(mutations, Mutation{Key: testHead(space, did), Value: []byte("old-head")}, Mutation{Key: []byte(string(spacePrefix(space)) + "heads/" + encodePart(did)), Value: []byte(did)}, Mutation{Key: []byte(string(spacePrefix(space)) + "repo/" + encodePart(did) + "/index/record"), Value: []byte("old-index")})
			}
			_, err := s.Apply(context.Background(), testRows(testRecord("space:a", "did:plc:a", 1), testRecord("space:b", "did:plc:a", 2), testRecord("space:a", "did:plc:b", 3)), mutations)
			require.NoError(t, err)
			pointer := []byte("source/receipts/" + encodePart("space:a") + "/" + encodePart("did:plc:a") + "/old")
			payloadKey := []byte(string(spacePrefix("space:a")) + "repo/" + encodePart("did:plc:a") + "/receipt/old")
			require.NoError(t, s.State().Journal([]Mutation{{Key: payloadKey, Value: []byte("signed-old-hint")}, {Key: pointer, Value: payloadKey}}))
			marker := segment.Event{Kind: kind, Space: "space:a", DID: "did:plc:a", WitnessedAt: 10}
			if kind == segment.KindScope {
				marker.Payload, err = segment.MarshalScope(segment.ScopeData{Operation: "repoRemoved", Cause: "withdrawn"})
				require.NoError(t, err)
			}
			// Simulate block fsync before the complete reset/removal group could
			// stage its source mutations. Recovery must force verified full repair.
			require.NoError(t, s.writer.Append(context.Background(), &marker))
			require.NoError(t, s.writer.Flush(context.Background()))
			require.NoError(t, s.writer.Close())
			require.NoError(t, st.Close())
			recovered, reopened := directSink(t, dir, nil)
			defer func() { _ = reopened.Close() }()
			defer func() { _ = recovered.writer.Close() }()
			require.NoError(t, recovered.recover(context.Background()))
			rows, err := recovered.State().Scan([]byte(string(spacePrefix("space:a")) + "repo/" + encodePart("did:plc:a") + "/"))
			require.NoError(t, err)
			require.Equal(t, []Mutation{{Key: payloadKey, Value: []byte("signed-old-hint")}}, rows, "recovery invalidates applied state, never silently consumes a repair receipt")
			_, found, err := recovered.State().Get([]byte(string(spacePrefix("space:a")) + "heads/" + encodePart("did:plc:a")))
			require.NoError(t, err)
			require.False(t, found)
			_, found, err = recovered.State().Get(pointer)
			require.NoError(t, err)
			require.True(t, found, "receipt pointer remains paired with its repair payload")
			for _, identity := range [][2]string{{"space:b", "did:plc:a"}, {"space:a", "did:plc:b"}} {
				_, found, err := recovered.State().Get(testHead(identity[0], identity[1]))
				require.NoError(t, err)
				require.True(t, found)
			}
			// Removal/reset is not an account/space deletion. A subsequently
			// verified replacement is admitted above the old marker's fence.
			ev := testRecord("space:a", "did:plc:a", 4)
			ev.Kind = segment.KindCreateResync
			seq, err := recovered.Apply(context.Background(), testRows(ev), []Mutation{{Key: testHead("space:a", "did:plc:a"), Value: []byte("new-verified-head")}})
			require.NoError(t, err)
			require.Greater(t, seq, marker.Seq)
		})
	}
}

func TestCleanStreamResetRetiresOnlyItsOwnReceipts(t *testing.T) {
	s, st := directSink(t, t.TempDir(), nil)
	defer func() { _ = st.Close() }()
	defer func() { _ = s.writer.Close() }()
	repo := string(spacePrefix("space:a")) + "repo/" + encodePart("did:plc:a") + "/"
	oldReceipt, lateReceipt := []byte(repo+"receipt/old"), []byte(repo+"receipt/late")
	pointerPrefix := "source/receipts/" + encodePart("space:a") + "/" + encodePart("did:plc:a") + "/"
	oldPointer, latePointer := []byte(pointerPrefix+"old"), []byte(pointerPrefix+"late")
	require.NoError(t, s.State().Journal([]Mutation{{Key: oldReceipt, Value: []byte("old-hint")}, {Key: oldPointer, Value: oldReceipt}}))
	paused := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	applied := make(chan error, 1)
	go func() {
		_, err := s.Apply(context.Background(), func(yield func(segment.Event, error) bool) {
			if !yield(segment.Event{Kind: segment.KindSync, Space: "space:a", DID: "did:plc:a", WitnessedAt: 1}, nil) {
				return
			}
			if !yield(testRecord("space:a", "did:plc:a", 1), nil) {
				return
			}
			close(paused)
			<-release
		}, []Mutation{{Key: testHead("space:a", "did:plc:a"), Value: []byte("verified-head")}, {Key: oldReceipt, Delete: true}, {Key: oldPointer, Delete: true}})
		applied <- err
	}()
	select {
	case <-paused:
	case <-time.After(15 * time.Second):
		t.Fatal("stream never reached explicit pause")
	}
	journaled := make(chan error, 1)
	go func() {
		journaled <- s.State().Journal([]Mutation{{Key: lateReceipt, Value: []byte("late-hint")}, {Key: latePointer, Value: lateReceipt}})
	}()
	select {
	case err := <-journaled:
		require.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("late receipt waited for source iteration")
	}
	release <- struct{}{}
	select {
	case err := <-applied:
		require.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("clean source stream did not finish")
	}
	for _, key := range [][]byte{testHead("space:a", "did:plc:a"), lateReceipt, latePointer} {
		_, found, err := s.State().Get(key)
		require.NoError(t, err)
		require.True(t, found, "resync must preserve newer journaled receipts and their pointers")
	}
	for _, key := range [][]byte{oldReceipt, oldPointer} {
		_, found, err := s.State().Get(key)
		require.NoError(t, err)
		require.False(t, found, "only the explicit source receipt group is consumed")
	}
}
