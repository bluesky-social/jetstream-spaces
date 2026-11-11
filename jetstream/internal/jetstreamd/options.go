// Package jetstreamd builds the archive runtime used by space-sync.
package jetstreamd

import (
	"context"
	"io"
	"net"
	"time"

	"github.com/bluesky-social/space-sync/jetstream/internal/crashpoint"
	"github.com/bluesky-social/space-sync/jetstream/internal/endpoint"
	"github.com/bluesky-social/space-sync/jetstream/internal/ingest"
	"github.com/bluesky-social/space-sync/jetstream/internal/ingest/orchestrator"
	"github.com/bluesky-social/space-sync/jetstream/internal/store"
	"github.com/bluesky-social/space-sync/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/prometheus/client_golang/prometheus"
)

// PhaseBarrier is a test hook that can pause execution after a major
// lifecycle phase before the daemon advances to the next phase.
type PhaseBarrier func(context.Context) error

type CompactionPassResult struct {
	Watermark uint64
	Err       error
}

// Options configures one archive runtime and its authenticated source.
type Options struct {
	PublicAddr string
	DebugAddr  string
	DataDir    string
	// MetricsRegistry, when non-nil, is the Prometheus registry shared by the
	// runtime and its embedding process. The debug /metrics endpoint serves it.
	MetricsRegistry         *prometheus.Registry
	Source                  *orchestrator.Source
	ServingGate             *ServingGate
	Routes                  []Route
	Endpoints               endpoint.Family
	RequiredProtocolVersion int
	FormatVersion           uint16
	MaxSegmentBytes         int64
	MaxEventsPerBlock       int
	// StorageFS is the filesystem for Jetstream-owned durable storage under
	// DataDir (segments + Pebble). Nil uses the host OS filesystem.
	StorageFS          vfs.FS
	OTelServiceName    string
	LogLevel           string
	LogFormat          string
	LogOutput          io.Writer
	ShutdownTimeout    time.Duration
	ClientDrainTimeout time.Duration

	// Headless, when true, skips the public/debug HTTP server (no TCP
	// listener). The ingestion path runs unchanged. Production leaves it
	// false; lifecycle tests use it to run with no sockets.
	Headless bool

	// PublicListener and DebugListener, when non-nil, are served by the
	// public/debug HTTP servers instead of binding TCP. Production leaves
	// them nil; tests can pass pipe-backed listeners
	// so the full runtime (including its public surface) runs with no socket
	// inside a synctest bubble. Ignored when Headless is true.
	PublicListener net.Listener
	DebugListener  net.Listener

	CursorLookback                 time.Duration
	CompactionCacheGrace           time.Duration
	PlanMaxDIDs                    int
	PlanMaxCollections             int
	PlanMaxEntries                 int
	PlanWholeSegmentThreshold      float64
	SubscribeReadLogRetentionBytes int
	SubscribeBlockCacheBytes       int
	SubscribeReadBatch             int
	SubscribeSlowWindow            time.Duration
	SubscribeSlowMinRate           float64
	CursorBlockIndexCacheSize      int
	CompactionInterval             time.Duration
	CompactionTombstoneCap         int
	CompactionRewriteWorkers       int

	BarrierBeforeCutover   PhaseBarrier
	BarrierAfterBootstrap  PhaseBarrier
	BarrierAfterMerge      PhaseBarrier
	OnCompactionPass       func(CompactionPassResult)
	OnBeforeCompactionPass func(targetWatermark uint64)
	CrashInjector          crashpoint.Injector
	// StoreFaultInjector is a test-only deterministic metadata-store write
	// fault seam (store.FaultInjector). nil in production, where it is never
	// installed on the store, so the fault path is unreachable. Used by the
	// oracle store-fault tier to fail selected persistence ops by name and
	// ordinal and assert the system fails loud rather than swallowing the
	// error. Mirrors CrashInjector's nil-in-prod contract.
	StoreFaultInjector store.FaultInjector
	// SegmentIOFaultInjector is a test-only deterministic segment-file I/O
	// fault seam (segment.IOFaultInjector), forwarded to the orchestrator so
	// every segment writer and compaction rewrite
	// consult it before each write/fsync/rename. nil in production. Used by
	// fault-injection tests to fail selected segment I/O ops by op
	// kind and ordinal and assert the system fails loud rather than
	// swallowing the error. Mirrors CrashInjector's nil-in-prod contract.
	SegmentIOFaultInjector segment.IOFaultInjector
}

func (o Options) effectiveSubscribeReadLogRetentionBytes() int {
	if o.SubscribeReadLogRetentionBytes > 0 {
		return o.SubscribeReadLogRetentionBytes
	}
	return int(ingest.DefaultReadLogRetentionBytes)
}
