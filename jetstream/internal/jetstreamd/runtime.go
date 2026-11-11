package jetstreamd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/space-sync/jetstream/internal/endpoint"
	"github.com/bluesky-social/space-sync/jetstream/internal/ingest"
	"github.com/bluesky-social/space-sync/jetstream/internal/ingest/orchestrator"
	"github.com/bluesky-social/space-sync/jetstream/internal/lifecycle"
	"github.com/bluesky-social/space-sync/jetstream/internal/manifest"
	"github.com/bluesky-social/space-sync/jetstream/internal/obs"
	"github.com/bluesky-social/space-sync/jetstream/internal/server"
	"github.com/bluesky-social/space-sync/jetstream/internal/store"
	"github.com/bluesky-social/space-sync/jetstream/internal/subscribe"
	"github.com/bluesky-social/space-sync/jetstream/internal/tombstone"
	"github.com/bluesky-social/space-sync/jetstream/internal/version"
	"github.com/bluesky-social/space-sync/jetstream/internal/xrpcapi"
	"golang.org/x/sync/errgroup"
)

// Runtime owns one archive backed by an authenticated source.
type Runtime struct {
	opts Options

	logger *slog.Logger

	tracerShutdown  obs.TracerShutdown
	cancelManifest  context.CancelFunc
	metaStore       *store.Store
	manifest        *manifest.Manifest
	visibility      *visibilitySource
	tail            *subscribe.Tail
	orchestrator    *orchestrator.Orchestrator
	steadyReady     chan struct{}
	steadyReadyOnce sync.Once
	server          *server.Server
	listenerReady   chan struct{}
	sourceClosed    bool

	runMu     sync.Mutex
	runCancel context.CancelFunc
	runDone   chan struct{}

	closeMu sync.Mutex
}

// Build constructs the production service graph without starting listeners or
// ingestion. Call Run to drive the graph, then Close during shutdown.
func Build(ctx context.Context, opts Options) (*Runtime, error) {
	if opts.Source == nil {
		return nil, errors.New("serve: Source is required")
	}
	if opts.CompactionInterval < 0 {
		return nil, fmt.Errorf("serve: --compaction-interval must be >= 0 (CompactionInterval must be >= 0), got %s", opts.CompactionInterval)
	}
	if opts.CompactionCacheGrace < 0 {
		return nil, fmt.Errorf("serve: --compaction-cache-grace must be >= 0 (CompactionCacheGrace must be >= 0), got %s", opts.CompactionCacheGrace)
	}
	if opts.CompactionTombstoneCap < 0 {
		return nil, fmt.Errorf("serve: --compaction-tombstone-cap must be >= 0 (CompactionTombstoneCap must be >= 0), got %d", opts.CompactionTombstoneCap)
	}
	if opts.CompactionRewriteWorkers < 0 {
		return nil, fmt.Errorf("serve: --compaction-rewrite-workers must be >= 0 (CompactionRewriteWorkers must be >= 0), got %d", opts.CompactionRewriteWorkers)
	}
	if opts.PlanMaxDIDs < 0 {
		return nil, fmt.Errorf("serve: --plan-max-dids must be >= 0 (PlanMaxDIDs must be >= 0), got %d", opts.PlanMaxDIDs)
	}
	if opts.PlanMaxDIDs > xrpcapi.DefaultPlanMaxDIDs {
		return nil, fmt.Errorf("serve: --plan-max-dids must be <= %d (PlanMaxDIDs must be <= %d), got %d", xrpcapi.DefaultPlanMaxDIDs, xrpcapi.DefaultPlanMaxDIDs, opts.PlanMaxDIDs)
	}
	if opts.PlanMaxCollections < 0 {
		return nil, fmt.Errorf("serve: --plan-max-collections must be >= 0 (PlanMaxCollections must be >= 0), got %d", opts.PlanMaxCollections)
	}
	if opts.PlanMaxCollections > xrpcapi.DefaultPlanMaxCollections {
		return nil, fmt.Errorf("serve: --plan-max-collections must be <= %d (PlanMaxCollections must be <= %d), got %d", xrpcapi.DefaultPlanMaxCollections, xrpcapi.DefaultPlanMaxCollections, opts.PlanMaxCollections)
	}
	if opts.PlanMaxEntries < 0 {
		return nil, fmt.Errorf("serve: --plan-max-entries must be >= 0 (PlanMaxEntries must be >= 0), got %d", opts.PlanMaxEntries)
	}
	if opts.PlanWholeSegmentThreshold <= 0 || opts.PlanWholeSegmentThreshold > 1 {
		return nil, fmt.Errorf("serve: --plan-whole-segment-threshold must be > 0 and <= 1 (PlanWholeSegmentThreshold must be > 0 and <= 1), got %g", opts.PlanWholeSegmentThreshold)
	}

	processLogger, err := obs.BuildLoggerFromStrings(opts.LogOutput, opts.LogLevel, opts.LogFormat)
	if err != nil {
		return nil, err
	}
	// processLogger is the bare per-process logger; downstream
	// subsystems (orchestrator and server) receive it
	// AS-IS so each can set its own `component` without slog stacking
	// duplicate keys (slog.With appends rather than replacing).
	//
	// logger is a component=main wrapper for runtime-level log lines.
	logger := processLogger.With(slog.String("component", "main"))
	slog.SetDefault(logger)

	info := version.Get()
	logger.Info("startup",
		"version", info.Version,
		"commit", info.Commit,
		"built", info.Date,
	)

	rt := &Runtime{
		opts:          opts,
		logger:        logger,
		steadyReady:   make(chan struct{}),
		listenerReady: make(chan struct{}),
	}
	cleanupTimeout := opts.ShutdownTimeout
	if cleanupTimeout <= 0 {
		cleanupTimeout = 30 * time.Second
	}
	fail := func(err error) (*Runtime, error) {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		rt.closeWithLogging(cleanupCtx)
		return nil, err
	}

	tracerShutdown, err := obs.SetupTracing(ctx, obs.TracingConfig{
		ServiceName: opts.OTelServiceName,
	})
	if err != nil {
		return nil, fmt.Errorf("setup tracing: %w", err)
	}
	rt.tracerShutdown = tracerShutdown

	metrics := obs.NewMetrics(opts.MetricsRegistry)
	storeMetrics := store.NewMetrics(metrics.Registry)
	segmentMetrics := obs.NewSegmentMetrics(metrics.Registry)
	subscribeMetrics := subscribe.NewMetrics(metrics.Registry)
	manifestMetrics := manifest.NewMetrics(metrics.Registry)

	if err := mkdirAllRuntimeFS(opts.StorageFS, opts.DataDir, 0o755); err != nil {
		return fail(fmt.Errorf("serve: create data dir %s: %w", opts.DataDir, err))
	}
	obs.RegisterDataDirFreeBytes(metrics.Registry, opts.DataDir)

	segmentsDir := filepath.Join(opts.DataDir, "segments")
	if err := mkdirAllRuntimeFS(opts.StorageFS, segmentsDir, 0o755); err != nil {
		return fail(fmt.Errorf("serve: create segments dir %s: %w", segmentsDir, err))
	}

	metaStore, err := store.Open(opts.DataDir, storeMetrics,
		store.WithFS(opts.StorageFS),
		store.WithFaultInjector(opts.StoreFaultInjector),
	)
	if err != nil {
		return fail(err)
	}
	rt.metaStore = metaStore

	manifestCtx, cancelManifest := context.WithCancel(ctx)
	rt.cancelManifest = cancelManifest
	mft, err := manifest.OpenBackground(manifestCtx, manifest.Options{
		SegmentsDir:         segmentsDir,
		FS:                  opts.StorageFS,
		BlockIndexCacheSize: opts.CursorBlockIndexCacheSize,
		Logger:              processLogger,
		Metrics:             manifestMetrics,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: open manifest: %w", err))
	}
	rt.manifest = mft
	rt.visibility, err = newVisibilitySource(mft, opts.DataDir)
	if err != nil {
		return fail(fmt.Errorf("serve: clear disposable visibility views: %w", err))
	}
	servingSource := rt.visibility
	allowEvent := rt.visibility.allows

	// writerPtr is published by the orchestrator once the steady-state
	// source opens its ingest.Writer; the cursor handler reads it
	// atomically. Before steady-state the lifecycle.IsSteadyState gate
	// returns 503, so the nil-pointer window is harmless.
	var writerPtr atomic.Pointer[ingest.Writer]

	tombstones := tombstone.New()
	// This state is owned and updated by the orchestrator, but xrpcapi sees
	// only its read-only deadline surface. It starts unknown, so archive
	// responses remain no-cache until steady-state scheduling is live.
	compactionSchedule := orchestrator.NewCompactionScheduleState()

	coldRd := subscribe.NewColdReader(subscribe.ColdReaderConfig{
		Manifest:        mft,
		WriterRef:       &writerPtr,
		FS:              opts.StorageFS,
		BlockCacheBytes: opts.SubscribeBlockCacheBytes,
		Metrics:         subscribeMetrics,
	})
	tail, err := subscribe.New(subscribe.Config{
		Logger:      processLogger,
		Metrics:     subscribeMetrics,
		ReadBatch:   opts.SubscribeReadBatch,
		SlowWindow:  opts.SubscribeSlowWindow,
		SlowMinRate: opts.SubscribeSlowMinRate,
	}, coldRd.Read, func() uint64 {
		if w := writerPtr.Load(); w != nil {
			return w.NextSeq()
		}
		return 0
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build subscribe tail: %w", err))
	}
	rt.tail = tail

	onSegmentSealed := func(idx uint64, path string) error {
		if rt.visibility != nil {
			return rt.visibility.publish(idx, path, false)
		}
		return mft.OnSegmentSealed(idx, path)
	}
	onSegmentCompacted := func(idx uint64, path string) error {
		if rt.visibility != nil {
			if err := rt.visibility.publish(idx, path, true); err != nil {
				return err
			}
		} else if err := mft.OnSegmentCompacted(idx, path); err != nil {
			return err
		}
		coldRd.InvalidateSegment(idx)
		return nil
	}
	onCompactionPass := func(result orchestrator.CompactionPassResult) {
		if opts.OnCompactionPass != nil {
			opts.OnCompactionPass(CompactionPassResult{Watermark: result.Watermark, Err: result.Err})
		}
	}
	orch, err := orchestrator.New(orchestrator.Config{
		DataDir:           opts.DataDir,
		FS:                opts.StorageFS,
		Store:             metaStore,
		Source:            opts.Source,
		FormatVersion:     opts.FormatVersion,
		MaxSegmentBytes:   opts.MaxSegmentBytes,
		MaxEventsPerBlock: opts.MaxEventsPerBlock,
		Tombstones:        tombstones,
		// Bare logger; orchestrator.New attaches component=orchestrator
		// itself; the writer attaches its own component to the bare parent.
		Logger:                   processLogger,
		Metrics:                  orchestrator.NewMetrics(metrics.Registry, tombstones),
		IngestMetrics:            ingest.NewMetrics(metrics.Registry),
		SegmentMetrics:           segmentMetrics,
		ReadLogRetentionBytes:    int64(opts.effectiveSubscribeReadLogRetentionBytes()),
		IngestOnAfterSeal:        onSegmentSealed,
		OnSegmentCompacted:       onSegmentCompacted,
		SegmentManifestChecksums: mft.SegmentChecksums,
		CompactionInterval:       opts.CompactionInterval,
		CompactionSchedule:       compactionSchedule,
		CompactionTombstoneCap:   opts.CompactionTombstoneCap,
		CompactionRewriteWorkers: opts.CompactionRewriteWorkers,
		OnCompactionPass:         onCompactionPass,
		OnBeforeCompactionPass:   opts.OnBeforeCompactionPass,
		BarrierBeforeCutover:     phaseBarrier(opts.BarrierBeforeCutover),
		BarrierAfterBootstrap:    phaseBarrier(opts.BarrierAfterBootstrap),
		BarrierAfterMerge:        phaseBarrier(opts.BarrierAfterMerge),
		CrashInjector:            opts.CrashInjector,
		SegmentIOFaultInjector:   opts.SegmentIOFaultInjector,
		OnSteadyStateWriter: func(w *ingest.Writer) {
			// Fires after recovery and before the source resumes, so subscribers
			// read the writer-owned log from its first event.
			tail.SetReadLogSource(func() *ingest.ReadableLog { return w.ReadLog() })
			writerPtr.Store(w)
			if opts.ServingGate != nil {
				opts.ServingGate.SetReady(true)
			}
			rt.steadyReadyOnce.Do(func() { close(rt.steadyReady) })
		},
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build orchestrator: %w", err))
	}
	rt.orchestrator = orch

	srv := server.New(server.Config{
		PublicAddr:      opts.PublicAddr,
		DebugAddr:       opts.DebugAddr,
		ShutdownTimeout: opts.ShutdownTimeout,
		PublicListener:  opts.PublicListener,
		DebugListener:   opts.DebugListener,
		OnListening:     func() { close(rt.listenerReady) },
	}, processLogger, metrics)

	// HandlerDeps.WriterRef is read at request time via writerPtr.Load();
	// before steady-state, lifecycle.IsSteadyState gates with 503 so
	// nil-pointer reads are harmless.
	registerData := func(pattern string, h http.Handler) {
		srv.RegisterPublicRoute(pattern, opts.ServingGate.WrapValidated(h))
	}
	// The v2 stream serves at its lexicon-canonical XRPC path (proposal
	// 0015; #318). The Go 1.22 mux prefers this exact pattern over the
	// "/xrpc/" xrpcserver subtree registered below, so the bespoke
	// handler owns this one NSID while atmos xrpcserver keeps the rest.
	registerData("GET "+opts.Endpoints.Path(endpoint.SubscribeEvents), subscribe.NewHandler(subscribe.Subscription{
		Tail:                    tail,
		Store:                   metaStore,
		Manifest:                mft,
		FS:                      opts.StorageFS,
		WriterRef:               &writerPtr,
		Logger:                  processLogger,
		Metrics:                 subscribeMetrics,
		Lookback:                opts.CursorLookback,
		V2:                      true,
		RequiredProtocolVersion: opts.RequiredProtocolVersion,
		AllowEvent:              allowEvent,
		Ready: func(ctx context.Context) error {
			return opts.ServingGate.CheckReady(ctx)
		},
	}))

	// XRPC surface: whole-file segment download + listing. The atmos
	// xrpcserver routes /xrpc/{nsid}; mounting at the "/xrpc/" subtree
	// lets it own every jetstream NSID. Backed by the in-memory manifest,
	// which only tracks sealed (immutable) segments.
	xrpcMetrics := xrpcapi.NewMetrics(metrics.Registry)
	xrpcSrv := xrpcapi.New(xrpcapi.Config{
		Endpoints:               opts.Endpoints,
		Src:                     servingSource,
		Logger:                  processLogger,
		RequiredProtocolVersion: opts.RequiredProtocolVersion,
		Ready: func(ctx context.Context) error {
			if err := opts.ServingGate.CheckReady(ctx); err != nil {
				return err
			}
			if !lifecycle.IsSteadyState(metaStore) {
				return errors.New("bootstrap in progress")
			}
			if err := mft.Wait(ctx); err != nil {
				return fmt.Errorf("manifest warming up: %w", err)
			}
			return nil
		},
		CompactionCacheGrace: opts.CompactionCacheGrace,
		CompactionDeadline:   compactionSchedule,
		Plan: xrpcapi.PlanConfig{
			MaxDIDs:               opts.PlanMaxDIDs,
			MaxCollections:        opts.PlanMaxCollections,
			MaxEntries:            opts.PlanMaxEntries,
			WholeSegmentThreshold: opts.PlanWholeSegmentThreshold,
		},
		Metrics: xrpcMetrics,
		Tracer:  obs.Tracer("xrpcapi"),
		Dictionary: xrpcapi.DictionaryConfig{
			ID:    subscribe.DictionaryV2ID,
			Bytes: subscribe.DictionaryV2(),
		},
	})
	// Atmos v0.3.7 registers queries as GET-only. Keep HEAD narrowly scoped to
	// the two existing archive query URLs; the exact public-mux routes win over
	// the generic XRPC subtree without changing websocket or other XRPC methods.
	registerData("HEAD "+opts.Endpoints.Path(endpoint.GetSegment), xrpcSrv.HeadHandler(opts.Endpoints.NSID(endpoint.GetSegment)))
	registerData("HEAD "+opts.Endpoints.Path(endpoint.GetBlock), xrpcSrv.HeadHandler(opts.Endpoints.NSID(endpoint.GetBlock)))
	registerData("/xrpc/", xrpcSrv.Handler())
	for _, route := range opts.Routes {
		srv.RegisterPublicRoute(route.Pattern, route.Handler)
	}
	rt.server = srv

	return rt, nil
}

// PublicAddr returns the bound public listener address, or "" before Run binds.
func (r *Runtime) PublicAddr() string {
	if r == nil || r.server == nil {
		return ""
	}
	return r.server.PublicAddr()
}

// WaitSteadyState blocks until the steady-state writer has been published.
func (r *Runtime) WaitSteadyState(ctx context.Context) error {
	if r == nil || r.steadyReady == nil {
		return errors.New("runtime: not built")
	}
	select {
	case <-r.steadyReady:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Run starts the constructed service graph and blocks until shutdown or a
// fatal subsystem error.
func (r *Runtime) Run(ctx context.Context) (runErr error) {
	runCtx, cancelRun := context.WithCancel(ctx)
	runDone := make(chan struct{})
	r.runMu.Lock()
	if r.runDone != nil {
		r.runMu.Unlock()
		cancelRun()
		return errors.New("runtime: Run called more than once")
	}
	r.runCancel = cancelRun
	r.runDone = runDone
	r.runMu.Unlock()
	defer func() {
		cancelRun()
		r.runMu.Lock()
		r.runCancel = nil
		close(runDone)
		r.runMu.Unlock()
	}()

	g, gctx := errgroup.WithContext(runCtx)

	g.Go(r.goroutineRoot("manifest_cancel", func() error {
		<-gctx.Done()
		r.cancelManifestLoad()
		return nil
	}))

	g.Go(r.goroutineRoot("manifest_wait", func() error {
		if err := r.manifest.Wait(gctx); err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return fmt.Errorf("manifest load: %w", err)
		}
		return nil
	}))

	if !r.opts.Headless {
		g.Go(r.goroutineRoot("http_server", func() error {
			return r.server.Run(gctx)
		}))
	}

	g.Go(r.goroutineRoot("orchestrator", func() error {
		if !r.opts.Headless {
			select {
			case <-r.listenerReady:
			case <-gctx.Done():
				return gctx.Err()
			}
		}
		if err := r.manifest.Wait(gctx); err != nil {
			return fmt.Errorf("source manifest recovery: %w", err)
		}
		if r.opts.Source.Initialize != nil {
			if err := r.opts.Source.Initialize(r.metaStore); err != nil {
				return err
			}
		}
		if err := r.orchestrator.RecoverSource(gctx); err != nil {
			return fmt.Errorf("source recovery: %w", err)
		}
		if err := r.opts.Source.Start(gctx, r.metaStore); err != nil {
			return fmt.Errorf("source start: %w", err)
		}
		return r.orchestrator.Run(gctx)
	}))

	// Graceful client drain. Live websocket subscribers are hijacked
	// connections, so http.Server.Shutdown neither tracks nor closes
	// them -- without this they'd be severed abruptly (no close frame) on
	// process exit. On shutdown we send each subscriber a StatusGoingAway
	// close frame and wait up to ClientDrainTimeout for them to leave
	// cleanly. We keep this in the errgroup so g.Wait() blocks on the
	// drain: the process must not exit out from under a half-sent close
	// handshake. The drain context is rooted at Background (not gctx,
	// which is already cancelled by the time we drain) and bounded by the
	// option, so a wedged client can't delay exit past the budget.
	g.Go(r.goroutineRoot("client_drain", func() error {
		<-gctx.Done()
		drainCtx, drainCancel := context.WithTimeout(context.Background(), r.opts.ClientDrainTimeout)
		defer drainCancel()
		if err := r.tail.Shutdown(drainCtx); err != nil {
			r.logger.Warn("client drain did not complete within budget; severing remaining subscribers", "err", err)
		}
		return nil
	}))

	// Graceful shutdown surfaces as context.Canceled from the errgroup: the
	// orchestrator's steady-state consumer and the HTTP server both return
	// ctx.Err(). Suppress cancellation only when it came from the runtime's run
	// context, either caller cancellation or Runtime.Close.
	runErr = g.Wait()
	if errors.Is(runErr, context.Canceled) && runCtx.Err() != nil {
		runErr = nil
	}
	return runErr
}

func (r *Runtime) goroutineRoot(name string, fn func() error) func() error {
	return func() error {
		defer func() {
			if rec := recover(); rec != nil {
				info := version.Get()
				logger := slog.Default()
				if r != nil && r.logger != nil {
					logger = r.logger
				}
				logger.Error("panic in runtime goroutine",
					"goroutine", name,
					"panic", fmt.Sprint(rec),
					"panic_type", fmt.Sprintf("%T", rec),
					"stack", string(debug.Stack()),
					"go_version", runtime.Version(),
					"version", info.Version,
					"commit", info.Commit,
					"built", info.Date,
				)
				panic(rec)
			}
		}()
		return fn()
	}
}

// Close tears down resources owned by the runtime. It cancels and drains Run
// before closing shared stores; repeated calls are ignored for already-closed
// fields.
func (r *Runtime) Close(ctx context.Context) error {
	r.cancelManifestLoad()

	var errs []error

	runDrained := true
	if err := r.stopRun(ctx); err != nil {
		runDrained = false
		r.logger.Error("runtime run did not drain within budget; leaving shared stores open", "err", err)
		errs = append(errs, fmt.Errorf("runtime run drain: %w", err))
	}

	r.closeMu.Lock()
	defer r.closeMu.Unlock()
	if r.opts.Source != nil && !r.sourceClosed && runDrained {
		if err := r.opts.Source.Close(); err != nil {
			errs = append(errs, fmt.Errorf("source close: %w", err))
		}
		r.sourceClosed = true
	}

	if r.metaStore != nil && runDrained {
		if err := r.metaStore.Close(); err != nil {
			r.logger.Error("close metadata store", "err", err)
			errs = append(errs, fmt.Errorf("close metadata store: %w", err))
		}
		r.metaStore = nil
	}
	if r.tracerShutdown != nil && runDrained {
		if err := r.tracerShutdown(ctx); err != nil {
			r.logger.Error("tracer shutdown failed", "err", err)
			errs = append(errs, fmt.Errorf("tracer shutdown: %w", err))
		}
		r.tracerShutdown = nil
	}
	return errors.Join(errs...)
}

func (r *Runtime) stopRun(ctx context.Context) error {
	r.runMu.Lock()
	cancel := r.runCancel
	done := r.runDone
	r.runMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Runtime) closeWithLogging(ctx context.Context) {
	if err := r.Close(ctx); err != nil {
		r.logger.Error("runtime cleanup failed", "err", err)
	}
}

func (r *Runtime) cancelManifestLoad() {
	r.closeMu.Lock()
	cancel := r.cancelManifest
	r.cancelManifest = nil
	r.closeMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func phaseBarrier(barrier PhaseBarrier) orchestrator.PhaseBarrier {
	if barrier == nil {
		return nil
	}
	return func(ctx context.Context) error {
		return barrier(ctx)
	}
}

// PurgeScopes is invoked only while the archive facade has quiesced producers
// and drained its serving gate. It reuses the orchestrator's rewrite owner.
func (r *Runtime) PurgeScopes(ctx context.Context, w *ingest.Writer, snap tombstone.Snapshot, deactivated map[string]bool) error {
	if err := r.orchestrator.PurgeScopes(ctx, w, snap); err != nil {
		return err
	}
	if r.visibility != nil {
		return r.visibility.reset(ctx, deactivated)
	}
	return nil
}
