package archive

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/gt"
	"github.com/stretchr/testify/require"
)

func repoKey(space, did, suffix string) []byte {
	return []byte(string(spacePrefix(space)) + "repo/" + encodePart(did) + "/" + suffix)
}

func requireValue(t *testing.T, read func([]byte) ([]byte, bool, error), key []byte, want string) {
	t.Helper()
	value, found, err := read(key)
	require.NoError(t, err)
	require.True(t, found, "%s is missing", key)
	require.Equal(t, want, string(value))
}

func requireAbsent(t *testing.T, read func([]byte) ([]byte, bool, error), key []byte, msgAndArgs ...any) {
	t.Helper()
	_, found, err := read(key)
	require.NoError(t, err)
	require.False(t, found, msgAndArgs...)
}

func TestNewRejectsNegativeDurabilityInterval(t *testing.T) {
	_, err := New(Config{DataDir: t.TempDir(), Addr: "127.0.0.1:0", Upstream: &runtimeUpstream{}, DurabilityInterval: -time.Second})
	require.ErrorContains(t, err, "DurabilityInterval")
}

func TestAdmittedApplyIsReadableBeforeItsPeriodicDrain(t *testing.T) {
	const interval = 1500 * time.Millisecond
	ctx := context.Background()
	_, s, stop := launchRuntime(t, Config{DataDir: t.TempDir(), Addr: "127.0.0.1:0", Upstream: &runtimeUpstream{}, DurabilityInterval: interval})
	defer stop()
	state := s.State()
	receipt, head, index := repoKey("space:a", "did:plc:a", "receipt/1"), repoKey("space:a", "did:plc:a", "head"), repoKey("space:a", "did:plc:a", "index/app.example.record/same")
	require.NoError(t, state.Journal([]Mutation{{Key: receipt, Value: []byte("signed-hint")}}))
	retained, err := state.HasAuthor("did:plc:a")
	require.NoError(t, err)
	require.False(t, retained)

	admitted := time.Now()
	_, err = s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1)), []Mutation{{Key: head, Value: []byte("head1")}, {Key: index, Value: []byte("cid1")}, {Key: receipt, Delete: true}})
	require.NoError(t, err)

	rows, err := state.Scan(repoKey("space:a", "did:plc:a", ""))
	require.NoError(t, err)
	require.Equal(t, []Mutation{{Key: head, Value: []byte("head1")}, {Key: index, Value: []byte("cid1")}}, rows, "reads see the admitted head and index, not the consumed receipt")
	requireValue(t, state.Get, head, "head1")
	requireAbsent(t, state.Get, receipt, "the admitted transaction consumed the receipt")
	retained, err = state.HasAuthor("did:plc:a")
	require.NoError(t, err)
	require.True(t, retained)
	source, err := state.HasSourceAuthor("did:plc:a")
	require.NoError(t, err)
	require.True(t, source)
	authors, err := state.RetainedAuthors()
	require.NoError(t, err)
	require.Equal(t, []string{"did:plc:a"}, authors)

	requireAbsent(t, state.GetDurable, head, "the head is not durable before a drain")
	requireValue(t, state.GetDurable, receipt, "signed-hint")
	require.Eventually(t, func() bool {
		_, found, err := state.GetDurable(head)
		require.NoError(t, err)
		return found
	}, 15*time.Second, 5*time.Millisecond)
	require.GreaterOrEqual(t, time.Since(admitted), interval, "the periodic drain waits for the interval")
	requireValue(t, state.GetDurable, index, "cid1")
	requireAbsent(t, state.GetDurable, receipt, "the drain commits the receipt consumption with the head")
}

func TestPendingRepoResetHidesOlderDurableRows(t *testing.T) {
	ctx := context.Background()
	s, st := directSink(t, t.TempDir(), nil)
	defer func() { _ = st.Close() }()
	defer func() { _ = s.writer.Close() }()
	s.coordinator.durabilityInterval = time.Hour
	state := s.State()
	heads := []byte(string(spacePrefix("space:a")) + "heads/" + encodePart("did:plc:a"))
	other := repoKey("space:a", "did:plc:b", "index/c/1")
	_, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1), testRecord("space:a", "did:plc:b", 2)), []Mutation{
		{Key: repoKey("space:a", "did:plc:a", "head"), Value: []byte("old-head")},
		{Key: repoKey("space:a", "did:plc:a", "lthash"), Value: []byte("old-hash")},
		{Key: repoKey("space:a", "did:plc:a", "index/c/1"), Value: []byte("old-1")},
		{Key: repoKey("space:a", "did:plc:a", "index/c/2"), Value: []byte("old-2")},
		{Key: heads, Value: []byte("did:plc:a")},
		{Key: other, Value: []byte("other")},
	})
	require.NoError(t, err)
	require.NoError(t, s.writer.DrainDurability(ctx))

	resync := segment.Event{Kind: segment.KindSync, Space: "space:a", DID: "did:plc:a", WitnessedAt: 2}
	_, err = s.Apply(ctx, testRows(resync, testRecord("space:a", "did:plc:a", 3)), []Mutation{
		{Key: repoKey("space:a", "did:plc:a", "head"), Value: []byte("new-head")},
		{Key: repoKey("space:a", "did:plc:a", "index/c/3"), Value: []byte("new-3")},
	})
	require.NoError(t, err)
	want := []Mutation{
		{Key: repoKey("space:a", "did:plc:a", "head"), Value: []byte("new-head")},
		{Key: repoKey("space:a", "did:plc:a", "index/c/3"), Value: []byte("new-3")},
		{Key: other, Value: []byte("other")},
	}
	check := func() {
		t.Helper()
		rows, err := state.Scan(spacePrefix("space:a"))
		require.NoError(t, err)
		require.Equal(t, want, rows, "the reset hides older rows of its repo only")
		rows, err = state.Scan(repoKey("space:a", "did:plc:a", "index/"))
		require.NoError(t, err)
		require.Equal(t, want[1:2], rows)
		for _, key := range [][]byte{repoKey("space:a", "did:plc:a", "index/c/1"), repoKey("space:a", "did:plc:a", "lthash"), heads} {
			requireAbsent(t, state.Get, key, "%s survived the repo reset", key)
		}
		requireValue(t, state.Get, other, "other")
	}
	check()
	requireValue(t, state.GetDurable, repoKey("space:a", "did:plc:a", "index/c/1"), "old-1")
	require.NoError(t, s.writer.DrainDurability(ctx))
	requireAbsent(t, state.GetDurable, repoKey("space:a", "did:plc:a", "index/c/1"))
	check()
}

func TestUncleanStopBeforeDrainLosesOnlyReplayableWork(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, st := directSink(t, dir, nil)
	s.coordinator.durabilityInterval = time.Hour
	head := testHead("space:a", "did:plc:a")
	receipt := repoKey("space:a", "did:plc:a", "receipt/1")
	require.NoError(t, s.State().Journal([]Mutation{{Key: receipt, Value: []byte("signed-hint")}}))
	lost, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1)), []Mutation{{Key: head, Value: []byte("lost-head")}, {Key: receipt, Delete: true}})
	require.NoError(t, err)
	requireValue(t, s.State().Get, head, "lost-head")
	// The process dies before a block flush or drain: the open block and the
	// admitted metadata exist only in memory, so the writer is never closed.
	require.NoError(t, st.Close())

	restarted, reopened := directSink(t, dir, nil)
	defer func() { _ = reopened.Close() }()
	defer func() { _ = restarted.writer.Close() }()
	require.NoError(t, restarted.recover(ctx))
	requireAbsent(t, restarted.State().Get, head, "undurable metadata is lost")
	requireValue(t, restarted.State().Get, receipt, "signed-hint")
	retained, err := restarted.State().HasAuthor("did:plc:a")
	require.NoError(t, err)
	require.False(t, retained)
	require.Empty(t, ledgerRows(t, dir), "the unflushed row is lost, never invented")

	// The durable receipt re-derives the work under a new sequence.
	replayed, err := restarted.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1)), []Mutation{{Key: head, Value: []byte("replayed-head")}, {Key: receipt, Delete: true}})
	require.NoError(t, err)
	require.Greater(t, replayed, lost, "the client-visible sequence lease prevents reuse")
	require.NoError(t, restarted.writer.DrainDurability(ctx))
	requireValue(t, restarted.State().GetDurable, head, "replayed-head")
	requireAbsent(t, restarted.State().GetDurable, receipt)
	rows := ledgerRows(t, dir)
	require.Len(t, rows, 1)
	require.Equal(t, replayed, rows[0].Seq)
}

func TestCleanShutdownCommitsAdmittedMetadata(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	_, s, stop := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: &runtimeUpstream{}, DurabilityInterval: time.Hour})
	head := testHead("space:a", "did:plc:a")
	receipt := repoKey("space:a", "did:plc:a", "receipt/1")
	require.NoError(t, s.State().Journal([]Mutation{{Key: receipt, Value: []byte("signed-hint")}}))
	seq, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1)), []Mutation{{Key: head, Value: []byte("admitted-head")}, {Key: receipt, Delete: true}})
	require.NoError(t, err)
	requireAbsent(t, s.State().GetDurable, head)
	stop()

	_, restarted, stopRestarted := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: &runtimeUpstream{}, DurabilityInterval: time.Hour})
	defer stopRestarted()
	requireValue(t, restarted.State().GetDurable, head, "admitted-head")
	requireAbsent(t, restarted.State().GetDurable, receipt, "a clean stop commits the receipt consumption")
	rows := ledgerRows(t, dir)
	require.Len(t, rows, 1)
	require.Equal(t, seq, rows[0].Seq)
}

func TestFenceAndVisibilityTransactionsAreDurableOnReturn(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	u := &runtimeUpstream{bootstrap: func(ctx context.Context, s *Sink) error {
		_, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1), testRecord("space:b", "did:plc:b", 2)), nil)
		return err
	}}
	_, s, stop := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: u, DurabilityInterval: time.Hour})
	defer stop()
	state := s.State()
	ordinary := testHead("space:c", "did:plc:c")
	_, err := s.Apply(ctx, testRows(testRecord("space:c", "did:plc:c", 3)), []Mutation{{Key: ordinary, Value: []byte("ordinary")}})
	require.NoError(t, err)
	requireAbsent(t, state.GetDurable, ordinary, "an ordinary transaction is only admitted")

	payload, err := (&comatproto.SyncSubscribeRepos_Account{DID: "did:plc:a", Active: false, Status: gt.Some("deactivated")}).MarshalCBOR()
	require.NoError(t, err)
	status := []byte("source/account/status/" + encodePart("did:plc:a"))
	_, err = s.Apply(ctx, testRows(segment.Event{Kind: segment.KindAccount, DID: "did:plc:a", WitnessedAt: 20, Payload: payload}), []Mutation{{Key: status, Value: []byte("deactivated")}})
	require.NoError(t, err)
	requireValue(t, state.GetDurable, status, "deactivated")
	requireValue(t, state.GetDurable, ordinary, "ordinary")

	scope, err := segment.MarshalScope(segment.ScopeData{Operation: "spaceDeleted", Cause: "authority"})
	require.NoError(t, err)
	hint := []byte("source/hint/space-b")
	_, err = s.Apply(ctx, testRows(segment.Event{Kind: segment.KindScope, Space: "space:b", WitnessedAt: 30, Payload: scope}), []Mutation{{Key: hint, Value: []byte("consumed")}})
	require.NoError(t, err)
	requireValue(t, state.GetDurable, hint, "consumed")
	requireValue(t, state.GetDurable, []byte("source/deletedSpace/"+encodePart("space:b")), "1")
	for _, ev := range ledgerRows(t, dir) {
		require.False(t, ev.Space == "space:b" && ev.Kind.IsMaterialization(), "the space purge finishes before Apply returns")
	}
}

func TestJournalAfterAdmittedMutationKeepsAdmissionOrder(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, st := directSink(t, dir, nil)
	s.coordinator.durabilityInterval = time.Hour
	head := testHead("space:a", "did:plc:a")
	receipt := repoKey("space:a", "did:plc:a", "receipt/1")
	require.NoError(t, s.State().Journal([]Mutation{{Key: receipt, Value: []byte("first-hint")}}))
	_, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1)), []Mutation{{Key: head, Value: []byte("head1")}, {Key: receipt, Delete: true}})
	require.NoError(t, err)
	requireAbsent(t, s.State().GetDurable, head)

	// The same key is journaled again before its consumption is durable.
	require.NoError(t, s.State().Journal([]Mutation{{Key: receipt, Value: []byte("second-hint")}}))
	requireValue(t, s.State().Get, receipt, "second-hint")
	requireValue(t, s.State().GetDurable, receipt, "second-hint")
	requireValue(t, s.State().GetDurable, head, "head1")

	// No later commit can apply the older consumption over the newer receipt.
	require.NoError(t, s.writer.Close())
	require.NoError(t, st.Close())
	restarted, reopened := directSink(t, dir, nil)
	defer func() { _ = reopened.Close() }()
	defer func() { _ = restarted.writer.Close() }()
	require.NoError(t, restarted.recover(ctx))
	requireValue(t, restarted.State().Get, receipt, "second-hint")
	requireValue(t, restarted.State().Get, head, "head1")
}

func TestCommitTimeSuppressionDropsAdmittedMetadata(t *testing.T) {
	ctx := context.Background()
	s, st := directSink(t, t.TempDir(), nil)
	defer func() { _ = st.Close() }()
	defer func() { _ = s.writer.Close() }()
	s.coordinator.durabilityInterval = time.Hour
	head := testHead("space:a", "did:plc:a")
	receipt := repoKey("space:a", "did:plc:a", "receipt/1")
	require.NoError(t, s.State().Journal([]Mutation{{Key: receipt, Value: []byte("signed-hint")}}))
	_, err := s.Apply(ctx, testRows(testRecord("space:a", "did:plc:a", 1)), []Mutation{{Key: head, Value: []byte("doomed-head")}, {Key: receipt, Delete: true}})
	require.NoError(t, err)
	requireValue(t, s.State().Get, head, "doomed-head")

	require.NoError(t, s.State().Journal([]Mutation{{Key: []byte("source/deletedAccount/" + encodePart("did:plc:a")), Value: []byte("1")}}))
	require.NoError(t, s.writer.DrainDurability(ctx))
	requireAbsent(t, s.State().Get, head, "a dropped transaction stops being observed")
	requireAbsent(t, s.State().GetDurable, head)
	requireValue(t, s.State().Get, receipt, "signed-hint")
	retained, err := s.State().HasAuthor("did:plc:a")
	require.NoError(t, err)
	require.False(t, retained)
}

func TestReadsStayMonotonicAcrossDurabilityHandoff(t *testing.T) {
	ctx := context.Background()
	s, st := directSink(t, t.TempDir(), nil)
	defer func() { _ = st.Close() }()
	defer func() { _ = s.writer.Close() }()
	s.coordinator.durabilityInterval = time.Millisecond
	head := testHead("space:a", "did:plc:a")
	done := make(chan struct{})
	failures := make(chan error, 1)
	go func() {
		defer close(failures)
		last := ""
		for {
			select {
			case <-done:
				return
			default:
			}
			value, found, err := s.State().Get(head)
			if err == nil && last != "" && (!found || string(value) < last) {
				err = fmt.Errorf("get regressed from %s to %q (found=%t)", last, value, found)
			}
			if err == nil && found {
				last = string(value)
			}
			if err == nil && last != "" {
				var rows []Mutation
				rows, err = s.State().Scan(repoKey("space:a", "did:plc:a", ""))
				if err == nil && (len(rows) != 1 || string(rows[0].Value) < last) {
					err = fmt.Errorf("scan regressed below %s: %d rows", last, len(rows))
				}
			}
			if err != nil {
				failures <- err
				return
			}
		}
	}()
	for i := range 200 {
		rows := testRows(testRecord("space:a", "did:plc:a", byte(i)))
		if i%2 == 1 {
			rows = nil
		}
		_, err := s.Apply(ctx, rows, []Mutation{{Key: head, Value: fmt.Appendf(nil, "%04d", i)}})
		require.NoError(t, err)
	}
	close(done)
	require.NoError(t, <-failures)
	require.Eventually(t, func() bool {
		value, _, err := s.State().GetDurable(head)
		require.NoError(t, err)
		return string(value) == "0199"
	}, 15*time.Second, time.Millisecond)
}
