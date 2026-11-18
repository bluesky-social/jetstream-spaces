package orchestrator

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/crashpoint"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/lifecycle"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/obs"
)

// Orchestrator owns the ingestion-lifecycle state machine. Construct
// via New; call Run exactly once.
type Orchestrator struct {
	cfg Config
	// The writer receives the unadorned cfg.Logger so components do not
	// stack duplicate attributes on their log lines.
	logger *slog.Logger

	// rewriteMu serializes compaction and authenticated scope purges. Both
	// replace segment files through tmp-write, fsync, and rename.
	rewriteMu sync.Mutex
}

// New validates cfg and returns an Orchestrator ready to Run.
func New(cfg Config) (*Orchestrator, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Orchestrator{
		cfg:    cfg,
		logger: cfg.Logger.With(slog.String("component", "orchestrator")),
	}, nil
}

// Run reads the persisted lifecycle phase and dispatches to the
// matching entry path. Phase transitions during a single Run are
// internal — callers see one Run that returns when ctx is cancelled
// or the steady-state consumer exits.
//
// On a fresh data dir (no phase key), Run treats the data dir as
// PhaseBootstrap and writes that value before starting the source.
func (o *Orchestrator) Run(ctx context.Context) error {
	return obs.Span(ctx, func(ctx context.Context) error {
		phase, err := lifecycle.ReadPhase(o.cfg.Store)
		if err != nil {
			return fmt.Errorf("orchestrator: read phase: %w", err)
		}
		if phase == "" {
			phase = lifecycle.PhaseBootstrap
			if err := lifecycle.WritePhase(o.cfg.Store, phase, time.Now().UTC()); err != nil {
				return fmt.Errorf("orchestrator: write initial phase: %w", err)
			}
		}

		// Reclaim temporary segment files left by an interrupted rewrite.
		// The rewrite lock protects any concurrent scope purge.
		if err := o.withRewriteLock(func() error {
			return removeStaleCompactionTempsFS(o.cfg.FS, filepath.Join(o.cfg.DataDir, "segments"))
		}); err != nil {
			return err
		}

		o.logger.InfoContext(ctx, "starting", "phase", phase)

		switch phase {
		case lifecycle.PhaseBootstrap:
			o.cfg.Metrics.setPhase(PhaseGaugeBootstrap)
			if err := o.runSourceBootstrap(ctx); err != nil {
				return err
			}

			// runBootstrap returned cleanly: phase=merging is durably
			// written and the bootstrap-time subsystems are torn down.
			// Merge has NOT run and PhaseSteadyState has NOT been written;
			// fall through to do both.
			if o.cfg.BarrierAfterBootstrap != nil {
				if err := o.cfg.BarrierAfterBootstrap(ctx); err != nil {
					return fmt.Errorf("orchestrator: after-bootstrap barrier: %w", err)
				}
			}

			fallthrough
		case lifecycle.PhaseMerging:
			// Either we just got here from bootstrap (fallthrough — in
			// which case writeMergingPhase already set the gauge) or we
			// are resuming after a crash, where the gauge starts at zero
			// from prometheus default. Set it here for the resume case;
			// the bootstrap-fallthrough case is a harmless idempotent
			// re-set.
			o.cfg.Metrics.setPhase(PhaseGaugeMerging)

			// Catch up from the durable source journal, compact deletions,
			// and refresh the manifest before publishing steady state.
			if err := o.runSourceMerge(ctx); err != nil {
				return fmt.Errorf("orchestrator: merge: %w", err)
			}

			if err := o.writeSteadyStatePhase(); err != nil {
				return err
			}
			if err := o.simulateCrash(ctx, crashpoint.AfterSteadyPhaseBeforeSteadyRun); err != nil {
				return err
			}

			if o.cfg.BarrierAfterMerge != nil {
				if err := o.cfg.BarrierAfterMerge(ctx); err != nil {
					return fmt.Errorf("orchestrator: after-merge barrier: %w", err)
				}
			}

			fallthrough
		case lifecycle.PhaseSteadyState:
			return o.runSourceSteady(ctx)

		default:
			return fmt.Errorf("orchestrator: unrecognized phase %q", phase)
		}
	})
}

// withRewriteLock serializes segment replacements so a scope purge and
// periodic compaction cannot overwrite each other's changes.
func (o *Orchestrator) withRewriteLock(fn func() error) error {
	o.rewriteMu.Lock()
	defer o.rewriteMu.Unlock()
	return fn()
}

func (o *Orchestrator) simulateCrash(ctx context.Context, point crashpoint.Point) error {
	if o.cfg.CrashInjector == nil {
		return nil
	}
	return o.cfg.CrashInjector.SimulateCrash(ctx, point)
}
