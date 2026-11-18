package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/crashpoint"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/store"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/cockroachdb/errors/oserror"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/require"
)

var errStrictFSPowerLoss = errors.New("orchestrator: injected strict-FS power loss")

func TestRunDeleteCompaction_StrictMemPowerLossRewriteCrashpoints(t *testing.T) {
	t.Parallel()

	for _, point := range []crashpoint.Point{
		crashpoint.AfterSegmentRewriteTempWritten,
		crashpoint.AfterSegmentRewriteTempSynced,
		crashpoint.AfterSegmentRewriteRenamed,
		crashpoint.AfterSegmentRewriteDirSynced,
	} {
		t.Run(point.String(), func(t *testing.T) {
			t.Parallel()
			runStrictMemCompactionPowerLossCase(t, point)
		})
	}
}

func TestRunDeleteCompaction_StrictMemPowerLossCompactionCrashpoints(t *testing.T) {
	t.Parallel()

	for _, point := range []crashpoint.Point{
		crashpoint.AfterCompactionRewriteBeforeWatermark,
		crashpoint.AfterCompactionChunkWatermark,
	} {
		t.Run(point.String(), func(t *testing.T) {
			t.Parallel()
			runStrictMemCompactionPowerLossCase(t, point)
		})
	}
}

func runStrictMemCompactionPowerLossCase(t *testing.T, point crashpoint.Point) {
	t.Helper()

	fs := vfs.NewCrashableMem()
	syncStrictMemDir(t, fs, "/")
	const dataDir = "/data"
	segmentsDir := fs.PathJoin(dataDir, "segments")
	require.NoError(t, ingest.MkdirAllSyncedFS(fs, segmentsDir, 0o755, "orchestrator-test"))

	const did = "did:plc:rewrite"
	sealed := []segment.Event{
		{Seq: 1, WitnessedAt: 10, Kind: segment.KindCreate, DID: did, Collection: "app.bsky.feed.post", Rkey: "r", Rev: "1", Payload: []byte("old")},
		{Seq: 2, WitnessedAt: 20, Kind: segment.KindDelete, DID: did, Collection: "app.bsky.feed.post", Rkey: "r", Rev: "2"},
	}
	segPath := writeStrictMemSegment(t, fs, segmentsDir, 0, sealed)
	fs = fs.CrashClone(vfs.CrashCloneCfg{})

	liveSet := tombstone.New()
	for i := range sealed {
		require.NoError(t, liveSet.Observe(&sealed[i]))
	}

	st := openStrictMemStore(t, fs, dataDir)
	inj := &strictFSPowerLossPointInjector{point: point, fs: fs}
	o := newStrictMemCompactionOrchestrator(dataDir, fs, st, liveSet, inj)
	err := o.runDeleteCompaction(context.Background(), compactionMergeTail, nil)
	require.ErrorIsf(t, err, errStrictFSPowerLoss, "first compaction pass must fail at %s", point)
	require.Truef(t, inj.fired.Load(), "crashpoint %s did not fire", point)
	require.NotNil(t, inj.crashedFS)
	require.NoError(t, st.Close())
	fs = inj.crashedFS

	st = openStrictMemStore(t, fs, dataDir)
	t.Cleanup(func() { _ = st.Close() })
	o = newStrictMemCompactionOrchestrator(dataDir, fs, st, liveSet, nil)
	require.NoError(t, o.runDeleteCompaction(context.Background(), compactionMergeTail, nil))

	watermark, _, err := loadCompactionWatermark(st)
	require.NoError(t, err)
	require.Equal(t, uint64(2), watermark, "recovered pass must advance the compaction watermark")
	requireNoStrictMemTmp(t, fs, segPath+".tmp")

	got := readStrictMemSegment(t, fs, segPath)
	require.Len(t, got, 1, "recovered compaction must converge to the compacted segment")
	require.Equal(t, segment.KindDelete, got[0].Kind)
	require.Equal(t, uint64(2), got[0].Seq)
}

type strictFSPowerLossPointInjector struct {
	point     crashpoint.Point
	fs        *vfs.MemFS
	crashedFS *vfs.MemFS
	fired     atomic.Bool
}

func (i *strictFSPowerLossPointInjector) SimulateCrash(_ context.Context, point crashpoint.Point) error {
	if point != i.point {
		return nil
	}
	if !i.fired.CompareAndSwap(false, true) {
		return nil
	}
	i.crashedFS = i.fs.CrashClone(vfs.CrashCloneCfg{})
	return fmt.Errorf("%w: %s", errStrictFSPowerLoss, point)
}

func newStrictMemCompactionOrchestrator(
	dataDir string,
	fs *vfs.MemFS,
	st *store.Store,
	liveSet *tombstone.Set,
	inj crashpoint.Injector,
) *Orchestrator {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return &Orchestrator{
		cfg: Config{
			DataDir:                  dataDir,
			FS:                       fs,
			Store:                    st,
			Logger:                   logger,
			Tombstones:               liveSet,
			CompactionInterval:       time.Hour,
			CompactionRewriteWorkers: 1,
			CrashInjector:            inj,
		},
		logger: logger,
	}
}

func openStrictMemStore(t *testing.T, fs *vfs.MemFS, dataDir string) *store.Store {
	t.Helper()
	st, err := store.Open(dataDir, nil, store.WithFS(fs))
	require.NoError(t, err)
	return st
}

func writeStrictMemSegment(t *testing.T, fs *vfs.MemFS, dir string, idx uint64, events []segment.Event) string {
	t.Helper()
	path := fs.PathJoin(dir, ingest.SegmentFilename(idx))
	w, err := segment.New(segment.Config{Path: path, FS: fs, MaxEventsPerBlock: 2})
	require.NoError(t, err)
	for _, ev := range events {
		full, err := w.Append(ev)
		require.NoError(t, err)
		if full {
			require.NoError(t, w.Flush())
		}
	}
	_, err = w.Seal()
	require.NoError(t, err)
	return path
}

func readStrictMemSegment(t *testing.T, fs *vfs.MemFS, path string) []segment.Event {
	t.Helper()
	r, err := segment.Open(segment.ReaderConfig{Path: path, FS: fs})
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })
	var out []segment.Event
	for i := range int(r.Header().BlockCount) {
		events, err := r.DecodeBlock(i)
		require.NoError(t, err)
		out = append(out, events...)
	}
	return out
}

func syncStrictMemDir(t *testing.T, fs *vfs.MemFS, dir string) {
	t.Helper()
	f, err := fs.OpenDir(dir)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())
}

func requireNoStrictMemTmp(t *testing.T, fs *vfs.MemFS, path string) {
	t.Helper()
	_, err := fs.Stat(path)
	require.Truef(t, oserror.IsNotExist(err), "strict FS temp file %s should not exist after recovery: %v", path, err)
}
