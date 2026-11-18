package orchestrator

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/lifecycle"
	"github.com/stretchr/testify/require"
)

// Source failures must not commit the next phase or publish a writer to readers.
// A steady-state restart also has to recover before it becomes ready again.
func TestSourceFailurePreservesPhaseAndBlocksPublication(t *testing.T) {
	t.Parallel()
	for _, phase := range []lifecycle.Phase{lifecycle.PhaseBootstrap, lifecycle.PhaseMerging, lifecycle.PhaseSteadyState} {
		t.Run(string(phase), func(t *testing.T) {
			t.Parallel()
			fix := newSourceFixture(t, nil)
			require.NoError(t, lifecycle.WritePhase(fix.store, phase, time.Now().UTC()))
			sentinel := errors.New("source recovery failed")
			fail := func(context.Context, *ingest.Writer) error { return sentinel }
			fix.cfg.Source.Bootstrap = fail
			fix.cfg.Source.CatchUp = fail
			fix.cfg.Source.Run = func(context.Context, *ingest.Writer) error {
				t.Error("source Run called before recovery succeeded")
				return errors.New("unexpected source Run")
			}
			fix.cfg.OnSteadyStateWriter = func(*ingest.Writer) {
				t.Error("writer published before recovery succeeded")
			}
			o, err := New(fix.cfg)
			require.NoError(t, err)
			require.ErrorIs(t, o.Run(t.Context()), sentinel)
			got, err := lifecycle.ReadPhase(fix.store)
			require.NoError(t, err)
			require.Equal(t, phase, got)
		})
	}
}

func TestSourceUnexpectedExitFailsRuntime(t *testing.T) {
	t.Parallel()
	fix := newSourceFixture(t, nil)
	fix.cfg.Source.Run = func(context.Context, *ingest.Writer) error { return nil }
	o, err := New(fix.cfg)
	require.NoError(t, err)
	require.ErrorContains(t, o.Run(t.Context()), "source steady loop exited unexpectedly")
}
