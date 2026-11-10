package jetstreamd

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/space-sync/jetstream/internal/endpoint"
	"github.com/bluesky-social/space-sync/jetstream/internal/ingest"
	"github.com/bluesky-social/space-sync/jetstream/internal/ingest/orchestrator"
	"github.com/bluesky-social/space-sync/jetstream/internal/lifecycle"
	"github.com/bluesky-social/space-sync/jetstream/internal/store"
	"github.com/bluesky-social/space-sync/jetstream/internal/xrpcapi"
	"github.com/bluesky-social/space-sync/jetstream/segment"
	"github.com/stretchr/testify/require"
)

func TestRuntimePublicAddrBeforeRunIsEmpty(t *testing.T) {
	t.Parallel()

	t.Run("nil runtime", func(t *testing.T) {
		t.Parallel()
		var rt *Runtime
		require.Empty(t, rt.PublicAddr())
	})

	t.Run("zero value", func(t *testing.T) {
		t.Parallel()
		rt := &Runtime{}
		require.Empty(t, rt.PublicAddr())
	})

	t.Run("built before run", func(t *testing.T) {
		t.Parallel()
		rt, err := Build(t.Context(), testOptions(t))
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, rt.Close(context.Background()))
		})

		require.Empty(t, rt.PublicAddr())
	})
}

func TestGoroutineRoot_LogsPanicThenRethrows(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	rt := &Runtime{
		logger: slog.New(slog.NewJSONHandler(&buf, nil)),
	}

	var rec any
	func() {
		defer func() { rec = recover() }()
		_ = rt.goroutineRoot("test_root", func() error {
			panic("boom")
		})()
	}()

	require.Equal(t, "boom", rec)
	body := buf.String()
	require.Contains(t, body, `"msg":"panic in runtime goroutine"`)
	require.Contains(t, body, `"goroutine":"test_root"`)
	require.Contains(t, body, `"panic":"boom"`)
	require.Contains(t, body, `"panic_type":"string"`)
	require.Contains(t, body, `"stack":`)
	require.Contains(t, body, `"go_version":`)
	require.Contains(t, body, `"version":`)
	require.Contains(t, body, `"commit":`)
}

func TestOptionsValidateRejectsNegativeCompactionCacheGrace(t *testing.T) {
	t.Parallel()

	opts := testOptions(t)
	opts.CompactionCacheGrace = -time.Second
	_, err := Build(t.Context(), opts)
	require.ErrorContains(t, err, "CompactionCacheGrace must be >= 0")
}

func TestOptionsValidateRejectsNegativeCompactionRewriteWorkers(t *testing.T) {
	t.Parallel()

	opts := testOptions(t)
	opts.CompactionRewriteWorkers = -1
	_, err := Build(t.Context(), opts)
	require.ErrorContains(t, err, "CompactionRewriteWorkers must be >= 0")
}

func TestOptionsValidateAcceptsZeroPlanMaxEntries(t *testing.T) {
	t.Parallel()

	// 0 disables the planSnapshot entry cap (unbounded plan size). It must
	// build successfully rather than being rejected as a misconfiguration.
	opts := testOptions(t)
	opts.PlanMaxEntries = 0
	rt, err := Build(t.Context(), opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, rt.Close(context.Background()))
	})
}

func TestOptionsValidateRejectsInvalidPlanLimits(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		edit func(*Options)
		want string
	}{
		{
			name: "negative DIDs",
			edit: func(opts *Options) { opts.PlanMaxDIDs = -1 },
			want: "PlanMaxDIDs must be >= 0",
		},
		{
			name: "negative collections",
			edit: func(opts *Options) { opts.PlanMaxCollections = -1 },
			want: "PlanMaxCollections must be >= 0",
		},
		{
			name: "DIDs above wire limit",
			edit: func(opts *Options) { opts.PlanMaxDIDs = xrpcapi.DefaultPlanMaxDIDs + 1 },
			want: "PlanMaxDIDs must be <= 10000",
		},
		{
			name: "collections above wire limit",
			edit: func(opts *Options) { opts.PlanMaxCollections = xrpcapi.DefaultPlanMaxCollections + 1 },
			want: "PlanMaxCollections must be <= 100",
		},
		{
			name: "negative entries",
			edit: func(opts *Options) { opts.PlanMaxEntries = -1 },
			want: "PlanMaxEntries must be >= 0",
		},
		{
			name: "zero threshold",
			edit: func(opts *Options) { opts.PlanWholeSegmentThreshold = 0 },
			want: "PlanWholeSegmentThreshold must be > 0 and <= 1",
		},
		{
			name: "high threshold",
			edit: func(opts *Options) { opts.PlanWholeSegmentThreshold = 1.1 },
			want: "PlanWholeSegmentThreshold must be > 0 and <= 1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			opts := testOptions(t)
			tt.edit(&opts)
			_, err := Build(t.Context(), opts)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestClose_CancelsAndDrainsRunBeforeClosingStores(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	st, err := store.Open(dataDir, nil)
	require.NoError(t, err)
	require.NoError(t, lifecycle.WritePhase(st, lifecycle.PhaseSteadyState, time.Now().UTC()))
	require.NoError(t, st.Close())

	runEntered := make(chan struct{})
	opts := testOptions(t)
	opts.DataDir = dataDir
	opts.Headless = true
	opts.Source.Run = func(ctx context.Context, _ *ingest.Writer) error {
		close(runEntered)
		<-ctx.Done()
		return ctx.Err()
	}

	rt, err := Build(t.Context(), opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.Close(closeCtx)
	})

	done := make(chan error, 1)
	go func() { done <- rt.Run(t.Context()) }()

	select {
	case <-runEntered:
	case err := <-done:
		t.Fatalf("runtime exited before source Run blocked: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("runtime never reached source Run")
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, rt.Close(closeCtx))

	select {
	case err := <-done:
		require.NoError(t, err, "Close should drive Run through a graceful shutdown")
	case <-time.After(5 * time.Second):
		t.Fatal("Runtime.Close returned before Runtime.Run drained")
	}
	require.Nil(t, rt.metaStore, "Close must close the store only after Run drains")
}

func TestClose_FailedSourceDrainLeavesStoreOpen(t *testing.T) {
	t.Parallel()
	opts := testOptions(t)
	opts.Headless = true
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	opts.Source.Run = func(ctx context.Context, _ *ingest.Writer) error {
		close(entered)
		<-release
		return ctx.Err()
	}
	rt, err := Build(t.Context(), opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		require.NoError(t, rt.Close(context.Background()))
	})
	done := make(chan error, 1)
	go func() { done <- rt.Run(t.Context()) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("runtime exited before source started: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("runtime never started the source")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	require.ErrorContains(t, rt.Close(ctx), "runtime run drain")
	require.NoError(t, rt.metaStore.Set([]byte("probe"), []byte{1}, store.SyncWrites),
		"the store must remain open while the source can still write")
	releaseOnce.Do(func() { close(release) })
	require.NoError(t, rt.Close(context.Background()))
	require.NoError(t, <-done)
	require.Nil(t, rt.metaStore)
}

func TestRuntimeServesArchiveWithoutOperatorUIOrImportState(t *testing.T) {
	t.Parallel()
	opts := testOptions(t)
	rt, err := Build(t.Context(), opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rt.Close(context.Background())) })
	done := make(chan error, 1)
	go func() { done <- rt.Run(t.Context()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, rt.WaitSteadyState(ctx))

	client := &http.Client{Timeout: time.Second}
	for _, path := range []string{"/", "/status", "/subscribe",
		"/xrpc/network.bsky.jetstream.getCapabilities",
		"/xrpc/network.bsky.jetstream.getImportStatus"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+rt.PublicAddr()+path, nil)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Contains(t, []int{http.StatusNotFound, http.StatusNotImplemented}, resp.StatusCode, path)
	}
	for _, url := range []string{
		"http://" + rt.PublicAddr() + "/xrpc/network.bsky.jetstream.spaces.listSegments?protocolVersion=2",
		"http://" + rt.server.DebugAddr() + "/metrics",
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusOK, resp.StatusCode, url)
	}
	for _, name := range []string{"imports", "import-rules", "import-scratch"} {
		_, err := os.Stat(filepath.Join(opts.DataDir, name))
		require.True(t, os.IsNotExist(err), "%s must not be created: %v", name, err)
	}
	require.NoError(t, rt.Close(context.Background()))
	require.NoError(t, <-done)
}

func testOptions(t *testing.T) Options {
	t.Helper()
	return Options{
		PublicAddr: "127.0.0.1:0",
		DebugAddr:  "127.0.0.1:0",
		DataDir:    t.TempDir(),
		Source: &orchestrator.Source{
			Start:     func(context.Context, *store.Store) error { return nil },
			Bootstrap: func(context.Context, *ingest.Writer) error { return nil },
			CatchUp:   func(context.Context, *ingest.Writer) error { return nil },
			Run:       func(ctx context.Context, _ *ingest.Writer) error { <-ctx.Done(); return ctx.Err() },
			Close:     func() error { return nil },
		},
		Endpoints:                      endpoint.Spaces,
		RequiredProtocolVersion:        2,
		FormatVersion:                  segment.FormatVersion2,
		OTelServiceName:                "jetstream-test",
		LogLevel:                       "warn",
		LogFormat:                      "text",
		LogOutput:                      &bytes.Buffer{},
		ShutdownTimeout:                5 * time.Second,
		ClientDrainTimeout:             time.Second,
		CursorLookback:                 36 * time.Hour,
		PlanMaxDIDs:                    xrpcapi.DefaultPlanMaxDIDs,
		PlanMaxCollections:             xrpcapi.DefaultPlanMaxCollections,
		PlanMaxEntries:                 xrpcapi.DefaultPlanMaxEntries,
		PlanWholeSegmentThreshold:      xrpcapi.DefaultPlanWholeSegmentThreshold,
		SubscribeReadLogRetentionBytes: 1 << 20,
		SubscribeBlockCacheBytes:       1 << 20,
		SubscribeReadBatch:             128,
		SubscribeSlowWindow:            time.Second,
		SubscribeSlowMinRate:           5,
		CursorBlockIndexCacheSize:      32,
	}
}
