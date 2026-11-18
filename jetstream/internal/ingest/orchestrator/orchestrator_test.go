package orchestrator

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/lifecycle"
	"github.com/stretchr/testify/require"
)

// TestRun_EndToEnd_BootstrapToSteadyState walks the whole
// state machine in one Run. With a source whose bootstrap is empty,
// bootstrap drains immediately and the orchestrator transitions
// bootstrap → merging → steady_state, then runs the steady-state
// consumer until ctx is cancelled.
//
// Asserts:
//   - Phase progresses bootstrap → merging → steady_state.
//   - No public-ingestion backfill directory is created.
//   - data/segments/ contains at least one active file (the
//     steady-state writer rolled forward from the bootstrap writer).
//   - Run returns ctx.Err() on cancel.
func TestRun_EndToEnd_BootstrapToSteadyState(t *testing.T) {
	t.Parallel()

	fix := newSourceFixture(t, nil)
	dataDir, st := fix.dataDir, fix.store
	o, err := New(fix.cfg)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	done := make(chan error, 1)
	go func() { done <- o.Run(ctx) }()

	// Wait for the transition to steady_state.
	require.Eventually(t, func() bool {
		got, err := lifecycle.ReadPhase(st)
		return err == nil && got == lifecycle.PhaseSteadyState
	}, 10*time.Second, 50*time.Millisecond, "phase did not reach steady_state")

	// Source ingestion does not create public backfill artifacts.
	_, err = os.Stat(filepath.Join(dataDir, "backfill"))
	require.True(t, os.IsNotExist(err), "source ingestion must not create a backfill dir")

	// data/segments should have at least the active file the
	// steady-state writer opened (whether or not events have been
	// appended). Bootstrap produced no events because the source
	// supplied none, so there's exactly one fresh active file.
	mainSegs, err := filepath.Glob(filepath.Join(dataDir, "segments", "seg_*.jss"))
	require.NoError(t, err)
	require.NotEmpty(t, mainSegs, "expected at least one main segments file")

	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

func TestRun_BarrierAfterBootstrapBlocksBeforeMerge(t *testing.T) {
	t.Parallel()

	fix := newSourceFixture(t, nil)
	st := fix.store
	entered := make(chan struct{})
	release := make(chan struct{})

	fix.cfg.BarrierAfterBootstrap = func(ctx context.Context) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	o, err := New(fix.cfg)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- o.Run(ctx) }()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("barrier not reached")
	}
	phase, err := lifecycle.ReadPhase(st)
	require.NoError(t, err)
	require.Equal(t, lifecycle.PhaseMerging, phase)

	close(release)
	require.Eventually(t, func() bool {
		phase, err := lifecycle.ReadPhase(st)
		return err == nil && phase == lifecycle.PhaseSteadyState
	}, 5*time.Second, 20*time.Millisecond)
	cancel()
	<-done
}
