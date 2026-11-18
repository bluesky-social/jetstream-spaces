package orchestrator

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/crashpoint"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/store"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// PhaseBarrier can pause a lifecycle transition in recovery tests.
type PhaseBarrier func(context.Context) error

type CompactionPassResult struct {
	Watermark uint64
	Err       error
}

// Config supplies the authenticated source and shared archive resources.
type Config struct {
	DataDir           string
	Source            *Source
	FormatVersion     uint16
	MaxSegmentBytes   int64
	MaxEventsPerBlock int

	// FS stores both segment files and metadata. Nil uses the host filesystem.
	FS    vfs.FS
	Store *store.Store

	// Tombstones tracks superseded records above the compaction watermark.
	Tombstones     *tombstone.Set
	Logger         *slog.Logger
	Metrics        *Metrics
	IngestMetrics  *ingest.Metrics
	SegmentMetrics segment.SealObserver

	// ReadLogRetentionBytes bounds durable events retained for live readers.
	// Bootstrap retains only events that are not yet durable.
	ReadLogRetentionBytes int64

	IngestOnAfterSeal  func(idx uint64, path string) error
	OnSegmentCompacted func(idx uint64, path string) error
	// SegmentManifestChecksums snapshots resident checksums so recovery only
	// refreshes manifest entries whose segment files changed.
	SegmentManifestChecksums func() map[uint64]uint64

	CompactionBloomNarrowMaxDIDs int
	// Zero disables periodic compaction. Source recovery still compacts before
	// opening the serving gate, and authenticated purges always rewrite.
	CompactionInterval       time.Duration
	CompactionSchedule       *CompactionScheduleState
	CompactionTombstoneCap   int
	CompactionRewriteWorkers int

	OnCompactionPass       func(CompactionPassResult)
	OnBeforeCompactionPass func(targetWatermark uint64)
	OnSteadyStateWriter    func(*ingest.Writer)

	BarrierBeforeCutover  PhaseBarrier
	BarrierAfterBootstrap PhaseBarrier
	BarrierAfterMerge     PhaseBarrier

	// Recovery tests inject crashes and persistence faults at durable boundaries.
	CrashInjector          crashpoint.Injector
	SegmentIOFaultInjector segment.IOFaultInjector
}

func (c *Config) validate() error {
	if c.DataDir == "" {
		return fmt.Errorf("%w: DataDir is required", ErrInvalidConfig)
	}
	if c.Store == nil {
		return fmt.Errorf("%w: Store is required", ErrInvalidConfig)
	}
	if c.Source == nil {
		return fmt.Errorf("%w: Source is required", ErrInvalidConfig)
	}
	if c.Logger == nil {
		return fmt.Errorf("%w: Logger is required", ErrInvalidConfig)
	}
	return nil
}
