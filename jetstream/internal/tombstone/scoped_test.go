package tombstone

import (
	"testing"

	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/stretchr/testify/require"
)

func TestRecordAndRepoFencesAreNamespaceQualified(t *testing.T) {
	a := segment.Event{Seq: 1, Space: "space:a", DID: "did:plc:a", Kind: segment.KindCreate, Collection: "c", Rkey: "r"}
	b := a
	b.Space = "space:b"
	public := a
	public.Space = ""
	update := a
	update.Seq = 2
	update.Kind = segment.KindUpdate
	snap, err := Fold([]segment.Event{update}, 0)
	require.NoError(t, err)
	drop, _ := snap.ShouldDrop(&a)
	require.True(t, drop)
	drop, _ = snap.ShouldDrop(&b)
	require.False(t, drop)
	drop, _ = snap.ShouldDrop(&public)
	require.False(t, drop)
	for _, space := range []string{"space:a", ""} {
		reset := segment.Event{Seq: 3, Space: space, DID: a.DID, Kind: segment.KindSync}
		snap, err = Fold([]segment.Event{reset}, 0)
		require.NoError(t, err)
		for _, ev := range []segment.Event{a, b, public} {
			drop, reason := snap.ShouldDrop(&ev)
			require.Equal(t, ev.Space == space, drop, "reset=%q row=%q", space, ev.Space)
			if drop {
				require.Equal(t, "sync", reason)
			}
		}
	}
}

func TestRepoRemovalAccountAndSpaceDeletionHaveDistinctScopes(t *testing.T) {
	rows := []segment.Event{
		{Seq: 1, Space: "space:a", DID: "did:plc:a", Kind: segment.KindCreate},
		{Seq: 2, Space: "space:b", DID: "did:plc:a", Kind: segment.KindCreate},
		{Seq: 3, Space: "space:a", DID: "did:plc:b", Kind: segment.KindCreate},
		{Seq: 4, Space: "space:a", DID: "did:plc:a", Kind: segment.KindSync},
		{Seq: 5, Space: "space:a", DID: "did:plc:b", Kind: segment.KindDelete},
	}
	payload, err := segment.MarshalScope(segment.ScopeData{Operation: "repoRemoved", Cause: "withdrawn"})
	require.NoError(t, err)
	snap, err := Fold([]segment.Event{{Seq: 10, Space: "space:a", DID: "did:plc:a", Kind: segment.KindScope, Payload: payload}}, 0)
	require.NoError(t, err)
	for i, ev := range rows {
		drop, _ := snap.ShouldDrop(&ev)
		require.Equal(t, i == 0, drop)
	}
	deleted := segment.Event{Seq: 11, DID: "did:plc:a", Kind: segment.KindAccount, Payload: accountPayload(t, false, "deleted")}
	snap, err = Fold([]segment.Event{deleted}, 0)
	require.NoError(t, err)
	for _, ev := range rows {
		drop, _ := snap.ShouldDrop(&ev)
		require.Equal(t, ev.DID == deleted.DID, drop)
	}
	payload, err = segment.MarshalScope(segment.ScopeData{Operation: "spaceDeleted", Cause: "authority"})
	require.NoError(t, err)
	marker := segment.Event{Seq: 12, Space: "space:a", Kind: segment.KindScope, Payload: payload}
	snap, err = Fold([]segment.Event{marker}, 0)
	require.NoError(t, err)
	for _, ev := range rows {
		drop, _ := snap.ShouldDrop(&ev)
		require.Equal(t, ev.Space == marker.Space, drop)
	}
	drop, _ := snap.ShouldDrop(&marker)
	require.False(t, drop, "minimal lifecycle marker survives")
	later := rows[0]
	later.Seq = 13
	drop, _ = snap.ShouldDrop(&later)
	require.False(t, drop, "rewrite fence does not retroactively remove later generations")
}

func TestSpaceDeletionCannotBeDIDBloomNarrowed(t *testing.T) {
	set := New()
	payload, err := segment.MarshalScope(segment.ScopeData{Operation: "spaceDeleted"})
	require.NoError(t, err)
	require.NoError(t, set.Observe(&segment.Event{Seq: 9, Space: "space:a", Kind: segment.KindScope, Payload: payload}))
	require.Equal(t, 1, set.Len())
	require.Positive(t, set.ApproxBytes())
	rebuilt := New()
	rebuilt.Replace(set.Snapshot())
	require.Equal(t, set.Snapshot(), rebuilt.Snapshot())
	set.Evict(8)
	require.Equal(t, 1, set.Len())
	set.Evict(9)
	require.Zero(t, set.Len())
	require.Zero(t, set.ApproxBytes())
}
