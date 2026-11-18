package ingest

import (
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/stretchr/testify/require"
)

func TestBlockCountRotationPreservesEveryRow(t *testing.T) {
	for _, workers := range []int{0, 2} {
		for _, mode := range []string{"batch", "single", "partial-drain"} {
			t.Run(fmt.Sprintf("workers=%d/%s", workers, mode), func(t *testing.T) {
				cfg := Config{SegmentsDir: filepath.Join(t.TempDir(), "segments"), Store: newTestStore(t), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), MaxSegmentBytes: 1 << 40, MaxBlocksPerSegment: 3, MaxEventsPerBlock: 2, AsyncFlushWorkers: workers}
				w, err := Open(cfg)
				require.NoError(t, err)
				t.Cleanup(func() { _ = w.Close() })
				rows := make([]segment.Event, 17)
				for i := range rows {
					rows[i] = segment.Event{Kind: segment.KindCreate, DID: "did:plc:blockrotation", Collection: "com.example.record", Rkey: fmt.Sprint(i), WitnessedAt: int64(i + 1)}
				}
				if mode == "batch" {
					require.NoError(t, w.AppendBatch(t.Context(), rows))
				} else {
					for i := range rows {
						require.NoError(t, w.Append(t.Context(), &rows[i]))
						if mode == "partial-drain" {
							require.NoError(t, w.DrainDurability(t.Context()))
						}
					}
				}
				require.NoError(t, w.SealActiveAndClose())
				files, err := SegmentFiles(cfg.SegmentsDir)
				require.NoError(t, err)
				require.Greater(t, len(files), 1, "byte threshold cannot cause these rotations")
				var seq uint64
				for _, file := range files {
					r, err := segment.Open(segment.ReaderConfig{Path: file.Path})
					require.NoError(t, err)
					require.LessOrEqual(t, r.Header().BlockCount, uint32(3))
					for block := range r.Blocks() {
						decoded, err := r.DecodeBlock(block)
						require.NoError(t, err)
						for _, row := range decoded {
							seq++
							require.Equal(t, seq, row.Seq)
							require.Equal(t, fmt.Sprint(seq-1), row.Rkey)
						}
					}
					require.NoError(t, r.Close())
				}
				require.Equal(t, uint64(len(rows)), seq)
			})
		}
	}
}

func TestBlockCountRotationAfterResumingFullActiveSegment(t *testing.T) {
	cfg := Config{SegmentsDir: filepath.Join(t.TempDir(), "segments"), Store: newTestStore(t), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), MaxSegmentBytes: 1 << 40, MaxBlocksPerSegment: 3, MaxEventsPerBlock: 2, AsyncFlushWorkers: 2}
	w, err := Open(cfg)
	require.NoError(t, err)
	for range 3 {
		require.NoError(t, w.Append(t.Context(), &segment.Event{Kind: segment.KindCreate, DID: "did:plc:resume"}))
		require.NoError(t, w.DrainDurability(t.Context()))
	}
	require.NoError(t, w.Close())
	w, err = Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	require.NoError(t, w.Append(t.Context(), &segment.Event{Kind: segment.KindCreate, DID: "did:plc:resume"}))
	require.Equal(t, uint64(1), w.ActiveIndex())
	r, err := segment.Open(segment.ReaderConfig{Path: filepath.Join(cfg.SegmentsDir, SegmentFilename(0))})
	require.NoError(t, err)
	defer func() { _ = r.Close() }()
	require.Equal(t, uint32(3), r.Header().BlockCount)
}

func TestBlockCountLimitCannotExceedReaderCapacity(t *testing.T) {
	cfg := Config{SegmentsDir: t.TempDir(), Store: newTestStore(t), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), MaxBlocksPerSegment: segment.MaxBlockCount + 1}
	_, err := Open(cfg)
	require.ErrorIs(t, err, ErrInvalidConfig)
	cfg.MaxBlocksPerSegment = 0
	cfg.applyDefaults()
	require.Equal(t, segment.MaxBlockCount, cfg.MaxBlocksPerSegment)
}
