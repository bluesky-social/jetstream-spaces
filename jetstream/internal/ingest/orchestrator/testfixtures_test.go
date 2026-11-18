package orchestrator

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/crashpoint"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/store"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/stretchr/testify/require"
)

func ev(did, rev string, kind segment.Kind, witnessedAtMicros int64) segment.Event {
	return segment.Event{
		WitnessedAt: witnessedAtMicros,
		Kind:        kind,
		DID:         did,
		Collection:  "app.bsky.feed.post",
		Rkey:        "rkey-" + rev,
		Rev:         rev,
		Payload:     []byte("payload-" + rev),
	}
}

// pointErrorInjector simulates a crash at a single checkpoint by
// RETURNING an error there. The error unwinds the call stack, so all
// deferred cleanup (dst.Close, writer Close, etc.) still runs — this is
// a "recoverable error" model, NOT a faithful process death. It is
// sufficient for the checkpoints used here because each fires AFTER the
// durable fsync it names, so the on-disk/in-store state at the crash
// boundary is identical whether the process unwinds gracefully or is
// SIGKILLed. The oracle restart harness (oracleCrashInjector) provides
// the faithful SIGKILL model where cleanup-on-crash behavior matters.

type pointErrorInjector struct {
	point crashpoint.Point
	err   error
}

func (i pointErrorInjector) SimulateCrash(_ context.Context, point crashpoint.Point) error {
	if point == i.point {
		return i.err
	}
	return nil
}

// readDestEvents returns every event currently present in
// data/segments/, in seq-ascending order. Reader.Open insists on
// fully-sealed segments, so active segments use the recovery walker.

func readDestEvents(t *testing.T, dataDir string) []segment.Event {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dataDir, "segments", "seg_*.jss"))
	require.NoError(t, err)
	var out []segment.Event
	for _, m := range matches {
		rd, err := segment.Open(segment.ReaderConfig{Path: m})
		if errors.Is(err, segment.ErrActiveSegment) {
			require.NoError(t, segment.WalkActive(m, func(rows []segment.Event) error {
				out = append(out, rows...)
				return nil
			}))
			continue
		}
		require.NoError(t, err)
		for i := range int(rd.Header().BlockCount) {
			blk, err := rd.DecodeBlock(i)
			require.NoError(t, err)
			out = append(out, blk...)
		}
		_ = rd.Close()
	}
	return out
}

// sourceFixture replaces the external relay with the authenticated producer
// callbacks used by jetstream-spaces. It still uses the real writer and metadata DB.
type sourceFixture struct {
	dataDir string
	store   *store.Store
	cfg     Config
	started chan struct{}
}

func newSourceFixture(t *testing.T, catchUp []segment.Event) *sourceFixture {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(dir, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	fix := &sourceFixture{dataDir: dir, store: st, started: make(chan struct{})}
	var caughtUp bool
	var started sync.Once
	fix.cfg = Config{
		DataDir:       dir,
		Store:         st,
		FormatVersion: segment.FormatVersion2,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		Source: &Source{
			Bootstrap: func(context.Context, *ingest.Writer) error { return nil },
			CatchUp: func(ctx context.Context, w *ingest.Writer) error {
				if caughtUp {
					return nil
				}
				for i := range catchUp {
					if err := w.Append(ctx, &catchUp[i]); err != nil {
						return err
					}
				}
				caughtUp = true
				return nil
			},
			Run: func(ctx context.Context, _ *ingest.Writer) error {
				started.Do(func() { close(fix.started) })
				<-ctx.Done()
				return ctx.Err()
			},
		},
	}
	return fix
}
