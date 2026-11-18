package orchestrator

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/crashpoint"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/lifecycle"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/stretchr/testify/require"
)

// requireNoBootstrapArtifacts asserts that the bootstrap-phase
// live_segments tree is absent at end of Run. For the steady-state-
// startup test, this also confirms that public relay ingestion was not used.
func requireNoBootstrapArtifacts(t *testing.T, dataDir string) {
	t.Helper()
	_, err := os.Stat(filepath.Join(dataDir, "backfill", "live_segments"))
	require.True(t, errors.Is(err, os.ErrNotExist),
		"backfill/live_segments must not exist (bootstrap should have been skipped); stat err=%v", err)
}

// TestRun_ResumeFromMerging_AdvancesToSteadyState verifies the
// crash-recovery path where a process died after writing
// phase=merging but before writing phase=steady_state. On restart,
// Run skips bootstrap entirely, runs source catch-up, writes
// phase=steady_state, and starts the steady-state consumer.
func TestRun_ResumeFromMerging_AdvancesToSteadyState(t *testing.T) {
	t.Parallel()

	// Source catch-up recovers an Identity event before the orchestrator
	// advances to steady state.
	fix := newSourceFixture(t, []segment.Event{
		{Kind: segment.KindIdentity, DID: "did:plc:resume-test", WitnessedAt: 1000},
	})

	require.NoError(t, lifecycle.WritePhase(fix.store, lifecycle.PhaseMerging, time.Now().UTC()))

	o, err := New(fix.cfg)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	done := make(chan error, 1)
	go func() { done <- o.Run(ctx) }()

	require.Eventually(t, func() bool {
		got, err := lifecycle.ReadPhase(fix.store)
		return err == nil && got == lifecycle.PhaseSteadyState
	}, 5*time.Second, 20*time.Millisecond, "phase did not advance to steady_state")

	cancel()
	select {
	case err := <-done:
		require.True(t, err == nil || errors.Is(err, context.Canceled),
			"unexpected Run error: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancel")
	}

	// Source catch-up does not create public backfill artifacts.
	_, err = os.Stat(filepath.Join(fix.dataDir, "backfill"))
	require.True(t, os.IsNotExist(err))
}

func TestRun_CrashAfterSteadyPhaseBeforeSteadyRunLeavesSteadyPhase(t *testing.T) {
	t.Parallel()

	fix := newSourceFixture(t, []segment.Event{
		{Kind: segment.KindIdentity, DID: "did:plc:steady-crash", WitnessedAt: 1000},
	})
	require.NoError(t, lifecycle.WritePhase(fix.store, lifecycle.PhaseMerging, time.Now().UTC()))

	sentinel := errors.New("kill point: steady phase before steady run")
	fix.cfg.CrashInjector = pointErrorInjector{
		point: crashpoint.AfterSteadyPhaseBeforeSteadyRun,
		err:   sentinel,
	}

	o, err := New(fix.cfg)
	require.NoError(t, err)
	require.ErrorIs(t, o.Run(t.Context()), sentinel)

	got, err := lifecycle.ReadPhase(fix.store)
	require.NoError(t, err)
	require.Equal(t, lifecycle.PhaseSteadyState, got)
	_, err = os.Stat(filepath.Join(fix.dataDir, "backfill"))
	require.True(t, os.IsNotExist(err))
}

// TestRun_StartsCleanInSteadyState verifies that a process started
// against a data dir already at PhaseSteadyState skips bootstrap and
// merging entirely and runs the steady-state consumer until ctx is
// cancelled.
func TestRun_StartsCleanInSteadyState(t *testing.T) {
	t.Parallel()

	fix := newSourceFixture(t, nil)
	dataDir, st := fix.dataDir, fix.store
	require.NoError(t, lifecycle.WritePhase(st, lifecycle.PhaseSteadyState, time.Now().UTC()))
	fix.cfg.Source.Bootstrap = func(context.Context, *ingest.Writer) error {
		t.Error("steady-state restart must skip bootstrap")
		return errors.New("unexpected bootstrap")
	}
	o, err := New(fix.cfg)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	done := make(chan error, 1)
	go func() { done <- o.Run(ctx) }()

	// Cancel as soon as the steady-state consumer has actually
	// started the source — that proves Run dispatched into the
	// steady-state path. Bounded fallback timeout in case the
	// consumer never gets there.
	select {
	case <-fix.started:
	case err := <-done:
		t.Fatalf("Run exited before steady-state source started: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("steady-state source never started")
	}
	cancel()

	select {
	case err := <-done:
		require.True(t, err == nil || errors.Is(err, context.Canceled),
			"unexpected error: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}

	// Phase remains steady_state.
	got, err := lifecycle.ReadPhase(st)
	require.NoError(t, err)
	require.Equal(t, lifecycle.PhaseSteadyState, got)

	// Bootstrap and merging were skipped: the live_segments tree was
	// never built.
	requireNoBootstrapArtifacts(t, dataDir)
}
