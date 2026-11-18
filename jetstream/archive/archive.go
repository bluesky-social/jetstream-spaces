// Package archive exposes the Jetstream runtime to authenticated, verified
// producer adapters without leaking implementation-only packages.
package archive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/endpoint"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest/orchestrator"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/jetstreamd"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/store"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/xrpcapi"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// usedMetricsRegistries prevents a second runtime from sharing a registry that
// already holds the first runtime's collectors.
var usedMetricsRegistries sync.Map

type Mutation struct {
	Key    []byte
	Value  []byte
	Delete bool
}

type Upstream interface {
	Start(context.Context, *State) error
	Bootstrap(context.Context, *Sink) error
	CatchUp(context.Context, *Sink) error
	Run(context.Context, *Sink) error
	Close() error
}

type Route struct {
	Pattern string
	Handler http.Handler
}

type Config struct {
	DataDir   string
	Addr      string
	DebugAddr string
	// MetricsRegistry, when non-nil, is shared by the Jetstream runtime and the
	// embedding process. Source collectors register here to appear on the same
	// debug /metrics endpoint.
	MetricsRegistry *prometheus.Registry
	Upstream        Upstream
	Routes          []Route
	LogOutput       io.Writer
	// LogLevel selects the Jetstream runtime's log threshold: debug, info,
	// warn, or error. Empty selects info.
	LogLevel                 string
	ShutdownTimeout          time.Duration
	CompactionInterval       time.Duration
	CompactionRewriteWorkers int
	MaxSegmentBytes          int64
	MaxEventsPerBlock        int
	ReadLogRetentionBytes    int
	BlockCacheBytes          int
	// DurabilityInterval bounds how long an admitted ordinary source
	// transaction stays undurable when its block has not filled. Zero selects
	// one second.
	DurabilityInterval time.Duration
	// Listeners are optional socket-injection seams for embedding and tests.
	Listener      net.Listener
	DebugListener net.Listener
}

type Runtime struct {
	inner           *jetstreamd.Runtime
	coordinator     *coordinator
	shutdownTimeout time.Duration
}

func New(cfg Config) (*Runtime, error) {
	if cfg.DataDir == "" {
		return nil, errors.New("archive: DataDir is required")
	}
	if cfg.Upstream == nil {
		return nil, errors.New("archive: Upstream is required")
	}
	if cfg.Addr == "" && cfg.Listener == nil {
		return nil, errors.New("archive: Addr or Listener is required")
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
	if cfg.LogOutput == nil {
		cfg.LogOutput = os.Stderr
	}
	cfg.LogLevel = strings.ToLower(strings.TrimSpace(cfg.LogLevel))
	switch cfg.LogLevel {
	case "":
		cfg.LogLevel = "info"
	case "debug", "info", "warn", "error":
	default:
		return nil, fmt.Errorf("archive: invalid LogLevel %q (want debug|info|warn|error)", cfg.LogLevel)
	}
	if cfg.CompactionInterval < 0 {
		return nil, errors.New("archive: CompactionInterval must be nonnegative")
	}
	if cfg.CompactionInterval == 0 {
		cfg.CompactionInterval = time.Hour
	}
	if cfg.MaxSegmentBytes < 0 || cfg.MaxEventsPerBlock < 0 || cfg.ReadLogRetentionBytes < 0 || cfg.BlockCacheBytes < 0 {
		return nil, errors.New("archive: writer/cache limits must be nonnegative")
	}
	if cfg.DurabilityInterval < 0 {
		return nil, errors.New("archive: DurabilityInterval must be nonnegative")
	}
	if cfg.DurabilityInterval == 0 {
		cfg.DurabilityInterval = defaultDurabilityInterval
	}
	gate := jetstreamd.NewServingGate()
	c := &coordinator{gate: gate, dataDir: cfg.DataDir, spaces: make(map[string]uint64), accounts: make(map[string]uint64), durabilityInterval: cfg.DurabilityInterval}
	c.state = &State{coordinator: c}
	r := &Runtime{coordinator: c, shutdownTimeout: cfg.ShutdownTimeout}
	bind := func(ctx context.Context, w *ingest.Writer) error {
		c.applyMu.Lock()
		defer c.applyMu.Unlock()
		s := &Sink{coordinator: c, writer: w}
		c.sink = s
		w.SetDurableBatchHook(c.onDurableBatch)
		return s.recover(ctx)
	}
	source := &orchestrator.Source{
		Initialize: func(st *store.Store) error {
			c.state.store = st
			if err := c.loadFences(); err != nil {
				return err
			}
			if err := c.loadVisibility(); err != nil {
				return err
			}
			return c.loadPending()
		},
		Start:     func(ctx context.Context, st *store.Store) error { return cfg.Upstream.Start(ctx, c.state) },
		Prepare:   bind,
		Bootstrap: func(ctx context.Context, w *ingest.Writer) error { return cfg.Upstream.Bootstrap(ctx, c.sink) },
		CatchUp:   func(ctx context.Context, w *ingest.Writer) error { return cfg.Upstream.CatchUp(ctx, c.sink) },
		Run:       func(ctx context.Context, w *ingest.Writer) error { return cfg.Upstream.Run(ctx, c.sink) },
		Close:     cfg.Upstream.Close,
	}
	routes := make([]jetstreamd.Route, len(cfg.Routes))
	for i, route := range cfg.Routes {
		if route.Pattern == "" || route.Handler == nil {
			return nil, fmt.Errorf("archive: invalid route %d", i)
		}
		routes[i] = jetstreamd.Route{Pattern: route.Pattern, Handler: route.Handler}
	}
	if cfg.MetricsRegistry != nil {
		if _, loaded := usedMetricsRegistries.LoadOrStore(cfg.MetricsRegistry, struct{}{}); loaded {
			return nil, errors.New("archive: MetricsRegistry is already in use by another runtime")
		}
		// Reject a registry that already holds the standard collectors before
		// the runtime reaches obs.NewMetrics, where MustRegister would panic.
		goCollector := collectors.NewGoCollector()
		if err := cfg.MetricsRegistry.Register(goCollector); err != nil {
			return nil, fmt.Errorf("archive: MetricsRegistry already contains the standard Go collector: %w", err)
		}
		cfg.MetricsRegistry.Unregister(goCollector)
		processCollector := collectors.NewProcessCollector(collectors.ProcessCollectorOpts{})
		if err := cfg.MetricsRegistry.Register(processCollector); err != nil {
			return nil, fmt.Errorf("archive: MetricsRegistry already contains the standard process collector: %w", err)
		}
		cfg.MetricsRegistry.Unregister(processCollector)
	}
	inner, err := jetstreamd.Build(context.Background(), jetstreamd.Options{
		DataDir: cfg.DataDir, PublicAddr: cfg.Addr, DebugAddr: cfg.DebugAddr, MetricsRegistry: cfg.MetricsRegistry, Source: source,
		ServingGate: gate, Routes: routes, Endpoints: endpoint.Spaces, FormatVersion: segment.FormatVersion2,
		ShutdownTimeout: cfg.ShutdownTimeout, ClientDrainTimeout: cfg.ShutdownTimeout,
		// Purge closes every live reader before rewriting. Reconnect must replay
		// its inclusive cursor rather than silently starting past the marker.
		CursorLookback:     36 * time.Hour,
		CompactionInterval: cfg.CompactionInterval, CompactionRewriteWorkers: cfg.CompactionRewriteWorkers,
		MaxSegmentBytes: cfg.MaxSegmentBytes, MaxEventsPerBlock: cfg.MaxEventsPerBlock,
		SubscribeReadLogRetentionBytes: cfg.ReadLogRetentionBytes, SubscribeBlockCacheBytes: cfg.BlockCacheBytes,
		PlanMaxDIDs: xrpcapi.DefaultPlanMaxDIDs, PlanMaxCollections: xrpcapi.DefaultPlanMaxCollections, PlanMaxEntries: xrpcapi.DefaultPlanMaxEntries,
		PlanWholeSegmentThreshold: 0.8, LogLevel: cfg.LogLevel, LogFormat: "json", OTelServiceName: "space-archive",
		LogOutput:      cfg.LogOutput,
		PublicListener: cfg.Listener, DebugListener: cfg.DebugListener,
	})
	if err != nil {
		return nil, err
	}
	r.inner = inner
	c.runtime = inner
	return r, nil
}

func (r *Runtime) Run(ctx context.Context) error { return r.inner.Run(ctx) }
func (r *Runtime) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), r.shutdownTimeout)
	defer cancel()
	return r.inner.Close(ctx)
}
func (r *Runtime) Addr() string { return r.inner.PublicAddr() }
func (r *Runtime) WaitReady(ctx context.Context) error {
	if err := r.inner.WaitSteadyState(ctx); err != nil {
		return err
	}
	return r.coordinator.gate.WaitReady(ctx)
}
