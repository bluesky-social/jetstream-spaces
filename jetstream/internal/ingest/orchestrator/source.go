package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/lifecycle"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/store"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"golang.org/x/sync/errgroup"
)

// Source is the narrow producer seam used by the public archive facade. Receipt
// capture belongs to Start; canonical materialization still uses phase writers.
type Source struct {
	Initialize func(*store.Store) error
	Start      func(context.Context, *store.Store) error
	Prepare    func(context.Context, *ingest.Writer) error
	Bootstrap  func(context.Context, *ingest.Writer) error
	CatchUp    func(context.Context, *ingest.Writer) error
	Run        func(context.Context, *ingest.Writer) error
	Close      func() error
}

func (o *Orchestrator) openSourceWriter(ctx context.Context, steady bool) (*ingest.Writer, error) {
	phase, err := lifecycle.ReadPhase(o.cfg.Store)
	if err != nil {
		return nil, err
	}
	var retention int64
	if phase == lifecycle.PhaseSteadyState {
		retention = o.cfg.ReadLogRetentionBytes
	}
	w, err := ingest.Open(ingest.Config{
		DataDir: o.cfg.DataDir, SegmentsDir: filepath.Join(o.cfg.DataDir, "segments"), FS: o.cfg.FS,
		Store: o.cfg.Store, Logger: o.cfg.Logger, Metrics: o.cfg.IngestMetrics,
		SegmentMetrics: o.cfg.SegmentMetrics, FormatVersion: o.cfg.FormatVersion,
		MaxSegmentBytes: o.cfg.MaxSegmentBytes, MaxEventsPerBlock: o.cfg.MaxEventsPerBlock,
		ReserveClientVisibleSeqs: steady, UnreservedSeqsUnobservable: steady && phase != lifecycle.PhaseSteadyState,
		ReadLogRetentionBytes: retention, OnAfterSeal: o.cfg.IngestOnAfterSeal,
		OnAppend: func(ev *segment.Event) error {
			if phase == lifecycle.PhaseSteadyState && o.cfg.Tombstones != nil {
				return o.cfg.Tombstones.Observe(ev)
			}
			return nil
		}, SegmentIOFaultInjector: o.cfg.SegmentIOFaultInjector,
	})
	if err != nil {
		return nil, err
	}
	if o.cfg.Source.Prepare != nil {
		if err := o.cfg.Source.Prepare(ctx, w); err != nil {
			return nil, errors.Join(err, w.Close())
		}
	}
	return w, nil
}

func (o *Orchestrator) runSourceBootstrap(ctx context.Context) (err error) {
	w, err := o.openSourceWriter(ctx, false)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, w.Close()) }()
	if err = o.cfg.Source.Bootstrap(ctx, w); err != nil {
		return fmt.Errorf("orchestrator: source bootstrap: %w", err)
	}
	if err = w.DrainDurability(ctx); err != nil {
		return err
	}
	if o.cfg.BarrierBeforeCutover != nil {
		if err = o.cfg.BarrierBeforeCutover(ctx); err != nil {
			return err
		}
	}
	return o.writeMergingPhase()
}

func (o *Orchestrator) runSourceMerge(ctx context.Context) (err error) {
	w, err := o.openSourceWriter(ctx, true)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, w.Close()) }()
	// The durable source journal replaces relay live_segments. CatchUp captures
	// and consumes its own fence, without manufacturing a relay/cursor.
	if err = o.cfg.Source.CatchUp(ctx, w); err != nil {
		return fmt.Errorf("orchestrator: source catch-up: %w", err)
	}
	if err = w.DrainDurability(ctx); err != nil {
		return err
	}
	if err = o.runDeleteCompaction(ctx, compactionSteady, w); err != nil {
		return err
	}
	return o.reconcileCompactionManifestFromDisk(w.SegmentsDir())
}

func (o *Orchestrator) runSourceSteady(ctx context.Context) (err error) {
	o.cfg.Metrics.setPhase(PhaseGaugeSteadyState)
	if err = o.rebuildLiveTombstones(ctx); err != nil {
		return err
	}
	w, err := o.openSourceWriter(ctx, true)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, w.Close()) }()
	// Even persisted steady state must finish receipt/deletion recovery before
	// publishing a writer. A previous process may have died mid-purge.
	if err = o.cfg.Source.CatchUp(ctx, w); err != nil {
		return err
	}
	if err = w.DrainDurability(ctx); err != nil {
		return err
	}
	if err = o.runDeleteCompaction(ctx, compactionSteady, w); err != nil {
		return err
	}
	if err = o.reconcileCompactionManifestFromDisk(w.SegmentsDir()); err != nil {
		return err
	}
	if o.cfg.OnSteadyStateWriter != nil {
		o.cfg.OnSteadyStateWriter(w)
	}
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		err := o.cfg.Source.Run(gctx, w)
		if err == nil && gctx.Err() == nil {
			return errors.New("orchestrator: source steady loop exited unexpectedly")
		}
		return err
	})
	g.Go(func() error {
		err := o.runSteadyCompactor(gctx, w)
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	})
	return g.Wait()
}

// PurgeScopes uses the existing topology-preserving rewrite and manifest/cache
// refresh machinery. It deliberately ignores the compaction watermark: a
// privacy intent must be recoverable even if a prior pass committed its fence.
func (o *Orchestrator) PurgeScopes(ctx context.Context, w *ingest.Writer, snap tombstone.Snapshot) error {
	return o.withRewriteLock(func() error {
		if err := removeStaleCompactionTempsFS(o.cfg.FS, w.SegmentsDir()); err != nil {
			return err
		}
		if err := w.ForceRotate(ctx); err != nil {
			return err
		}
		sealed, _, err := o.listSealedCompactionSegments(w.SegmentsDir())
		if err != nil {
			return err
		}
		if err := o.applyCompactionChunk(ctx, sealed, snap, ^uint64(0), compactionSteady); err != nil {
			return err
		}
		if err := o.reconcileCompactionManifestFromDisk(w.SegmentsDir()); err != nil {
			return err
		}
		return w.ClearDurableReadLog()
	})
}

// RecoverSource runs before the upstream starts reading source admission flags.
// It borrows a phase-appropriate canonical writer, never opens a second writer.
func (o *Orchestrator) RecoverSource(ctx context.Context) error {
	phase, err := lifecycle.ReadPhase(o.cfg.Store)
	if err != nil {
		return err
	}
	w, err := o.openSourceWriter(ctx, phase == lifecycle.PhaseMerging || phase == lifecycle.PhaseSteadyState)
	if err != nil {
		return err
	}
	return w.Close()
}
