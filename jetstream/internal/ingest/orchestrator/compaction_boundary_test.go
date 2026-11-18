package orchestrator

import (
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/lifecycle"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/stretchr/testify/require"
)

// A delete recovered by CatchUp must compact the last bootstrap record,
// including when it is the first sequence after the bootstrap writer closes.
func TestSourceCatchUp_BoundarySeqCompacts(t *testing.T) {
	t.Parallel()

	// Catch-up recovers a delete of the bootstrapped record.
	del := ev("did:plc:a", "3l6", segment.KindDelete, 2000)
	del.Rkey = "rkey-boundary"
	fix := newSourceFixture(t, []segment.Event{del})
	fix.cfg.CompactionInterval = time.Hour // enable the merge-tail pass

	// Destination tree: one sealed bootstrap segment with the create at
	// seq 1, leaving seq/next = 2 so the merged delete lands at the
	// watermark-floor boundary.
	bw, err := ingest.Open(ingest.Config{
		SegmentsDir:   filepath.Join(fix.dataDir, "segments"),
		Store:         fix.store,
		FormatVersion: fix.cfg.FormatVersion,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	create := ev("did:plc:a", "3l5", segment.KindCreate, 1000)
	create.Rkey = "rkey-boundary"
	require.NoError(t, bw.Append(t.Context(), &create))
	require.NoError(t, bw.SealActiveAndClose())
	require.Equal(t, uint64(1), create.Seq, "precondition: bootstrap create at seq 1")

	require.NoError(t, lifecycle.WritePhase(fix.store, lifecycle.PhaseMerging, time.Now().UTC()))
	o, err := New(fix.cfg)
	require.NoError(t, err)
	require.NoError(t, o.runSourceMerge(t.Context()))

	// The merge-tail pass must have committed the boundary seq.
	w, ok, err := loadCompactionWatermark(fix.store)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(2), w, "merge-tail pass must commit the boundary watermark")

	// Anti-vacuity + contract: the delete merged at seq 2 (the boundary) and
	// its superseded create at seq 1 was physically dropped.
	got := readDestEvents(t, fix.dataDir)
	var sawDelete bool
	for _, e := range got {
		if e.Kind == segment.KindDelete && e.Rkey == "rkey-boundary" {
			sawDelete = true
			require.Equal(t, uint64(2), e.Seq, "delete must land exactly at the boundary seq")
		}
		require.False(t, e.Kind.IsMaterialization() && e.Rkey == "rkey-boundary" && e.Seq <= w,
			"oracle: superseded record row survived at/below the first-init watermark: seq=%d watermark=%d (m002 boundary miss is permanent: later fold windows are (W, target], exclusive below)", e.Seq, w)
	}
	require.True(t, sawDelete, "anti-vacuity: the boundary delete must survive the merge filter")
}
