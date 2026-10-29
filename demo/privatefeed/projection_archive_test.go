package main

import (
	"context"
	"errors"
	"io"
	"iter"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jetstream "github.com/bluesky-social/jetstream"
	"github.com/bluesky-social/jetstream/archive"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/cbor"
)

type projectionArchiveSource struct {
	initial []segment.Event
	sink    chan *archive.Sink
}

func (source *projectionArchiveSource) Start(context.Context, *archive.State) error { return nil }
func (source *projectionArchiveSource) Bootstrap(ctx context.Context, sink *archive.Sink) error {
	_, err := sink.Apply(ctx, projectionArchiveRows(source.initial...), nil)
	return err
}
func (source *projectionArchiveSource) CatchUp(context.Context, *archive.Sink) error { return nil }
func (source *projectionArchiveSource) Run(ctx context.Context, sink *archive.Sink) error {
	source.sink <- sink
	<-ctx.Done()
	return ctx.Err()
}
func (source *projectionArchiveSource) Close() error { return nil }

func projectionArchiveRows(rows ...segment.Event) iter.Seq2[segment.Event, error] {
	return func(yield func(segment.Event, error) bool) {
		for _, row := range rows {
			if !yield(row, nil) {
				return
			}
		}
	}
}

func projectionArchiveAccount(t *testing.T, active bool) segment.Event {
	t.Helper()
	value := map[string]any{"did": syncTestOwner, "active": active, "seq": int64(42), "time": "2026-10-22T00:00:00Z"}
	if !active {
		value["status"] = "deactivated"
	}
	raw, err := cbor.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return segment.Event{Kind: segment.KindAccount, DID: syncTestOwner, WitnessedAt: time.Now().UnixMicro(), Payload: raw}
}

func projectionArchiveRuntime(t *testing.T, ctx context.Context, initial ...segment.Event) (*archive.Runtime, *archive.Sink) {
	t.Helper()
	source := &projectionArchiveSource{sink: make(chan *archive.Sink, 1), initial: initial}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := archive.New(archive.Config{DataDir: t.TempDir(), Listener: listener, Upstream: source, LogOutput: io.Discard, ShutdownTimeout: 3 * time.Second, DurabilityInterval: 10 * time.Millisecond, MaxEventsPerBlock: 2, MaxSegmentBytes: 1 << 30})
	if err != nil {
		if closeErr := listener.Close(); closeErr != nil {
			t.Error(closeErr)
		}
		t.Fatal(err)
	}
	runtimeCtx, stopRuntime := context.WithCancel(ctx)
	runtimeDone := make(chan error, 1)
	go func() { runtimeDone <- runtime.Run(runtimeCtx) }()
	t.Cleanup(func() {
		stopRuntime()
		if err := runtime.Close(); err != nil {
			t.Error(err)
		}
		if err := <-runtimeDone; err != nil {
			t.Error(err)
		}
	})
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case sink := <-source.sink:
		return runtime, sink
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return nil, nil
	}
}

func projectionArchiveWait(t *testing.T, ctx context.Context, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("projection did not reach expected state: ", ctx.Err())
		}
	}
}

func TestProjectionRealArchiveRecoversAfterRestartWhileInactive(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	post := syncTestPut(t, 1, syncTestSpace, syncTestOwner, "historical", "retained before installation")
	runtime, sink := projectionArchiveRuntime(t, ctx,
		segment.Event{Kind: segment.KindCreate, Space: syncTestSpace, DID: syncTestOwner, Collection: syncTestCollection, Rkey: "historical", Rev: "3l54abcde2222", WitnessedAt: time.Now().UnixMicro(), Payload: post.Commit.RecordCBOR},
		projectionArchiveAccount(t, false))
	appDir := t.TempDir()
	store, err := openStore(appDir)
	if err != nil {
		t.Fatal(err)
	}
	sourceURL := "http://" + runtime.Addr()
	if err := initProjection(ctx, store, sourceURL); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DB.Exec("INSERT INTO spaces(space,owner,created_at) VALUES(?,?,?)", syncTestSpace, syncTestOwner, "2026-10-22T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	app := &App{store: store, cfg: Config{SyncURL: sourceURL, PostCollection: syncTestCollection}}
	startProjection := func() func() {
		projectionCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- app.runProjection(projectionCtx) }()
		var once sync.Once
		cleanup := func() {
			once.Do(func() {
				stop()
				if err := <-done; err != nil {
					t.Error(err)
				}
			})
		}
		t.Cleanup(cleanup)
		return cleanup
	}
	waitFor := func(condition func() bool) { projectionArchiveWait(t, ctx, condition) }
	stopProjection := startProjection()
	waitFor(func() bool { cursor, err := app.projectionCursor(ctx); return err == nil && cursor >= 2 })
	if syncTestVisible(t, app, syncTestOwner) != 0 {
		t.Fatal("inactive archive exposed retained records")
	}
	stopProjection()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = openStore(appDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	app.store = store
	if err := initProjection(ctx, store, sourceURL); err != nil {
		t.Fatal(err)
	}
	stopProjection = startProjection()
	if _, err := sink.Apply(ctx, projectionArchiveRows(projectionArchiveAccount(t, true)), nil); err != nil {
		t.Fatal(err)
	}
	waitFor(func() bool { return syncTestVisible(t, app, syncTestOwner) == 1 })
	if syncTestCount(t, app, "SELECT COUNT(*) FROM posts WHERE rkey='historical'") != 1 {
		t.Fatal("raw replay did not restore original scoped history")
	}
	stopProjection()
}

func TestProjectionRealArchiveRebuildIncludesUnsealedLiveChanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	row := func(seq uint64, space, did, key string) segment.Event {
		post := syncTestPut(t, seq, space, did, key, key)
		return segment.Event{Kind: segment.KindCreate, Space: space, DID: did, Collection: syncTestCollection, Rkey: key, Rev: "3l54abcde2222", WitnessedAt: time.Now().UnixMicro(), Payload: post.Commit.RecordCBOR}
	}
	runtime, sink := projectionArchiveRuntime(t, ctx,
		row(1, syncTestSpace, syncTestOwner, "historical"),
		row(2, syncTestOtherSpace, syncTestOther, "remove"),
		row(3, syncTestOtherSpace, syncTestOther, "keep"),
		projectionArchiveAccount(t, false))
	target, err := url.Parse("http://" + runtime.Addr())
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	var pause atomic.Bool
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/xrpc/network.bsky.jetstream.planSnapshot" && pause.Load() {
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	store, err := openStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := initProjection(ctx, store, server.URL); err != nil {
		t.Fatal(err)
	}
	for _, entry := range []struct{ space, owner string }{{syncTestSpace, syncTestOwner}, {syncTestOtherSpace, syncTestOther}} {
		if _, err := store.DB.Exec("INSERT INTO spaces(space,owner,created_at) VALUES(?,?,?)", entry.space, entry.owner, "2026-10-22T00:00:00Z"); err != nil {
			t.Fatal(err)
		}
	}
	app := &App{store: store, cfg: Config{SyncURL: server.URL, PostCollection: syncTestCollection}}
	streamCtx, stopStream := context.WithCancel(ctx)
	streamDone := make(chan error, 1)
	go func() { streamDone <- app.projectionStream(streamCtx, make(chan struct{}, 1)) }()
	t.Cleanup(func() {
		stopStream()
		if err := <-streamDone; err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.Error(err)
		}
	})
	projectionArchiveWait(t, ctx, func() bool { cursor, err := app.projectionCursor(ctx); return err == nil && cursor == 4 })
	if syncTestVisible(t, app, syncTestOther) != 2 {
		t.Fatal("normal archive stream lost the other owner's posts")
	}
	if _, err := sink.Apply(ctx, projectionArchiveRows(projectionArchiveAccount(t, true)), nil); err != nil {
		t.Fatal(err)
	}
	projectionArchiveWait(t, ctx, func() bool { cursor, err := app.projectionCursor(ctx); return err == nil && cursor == 5 })
	trigger, err := app.beginProjectionRebuild(ctx)
	if err != nil || trigger != 5 {
		t.Fatalf("trigger=%d err=%v", trigger, err)
	}
	pause.Store(true)
	rebuildCtx, stopRebuild := context.WithCancel(ctx)
	rebuildDone := make(chan error, 1)
	go func() { rebuildDone <- app.replayProjectionHistory(rebuildCtx, trigger) }()
	var rebuildWait sync.Once
	waitRebuild := func() {
		rebuildWait.Do(func() {
			stopRebuild()
			if err := <-rebuildDone; err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				t.Error(err)
			}
		})
	}
	t.Cleanup(waitRebuild)
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	remove := segment.Event{Kind: segment.KindDelete, Space: syncTestOtherSpace, DID: syncTestOther, Collection: syncTestCollection, Rkey: "remove", Rev: "3l54abcde2222", WitnessedAt: time.Now().UnixMicro()}
	if _, err := sink.Apply(ctx, projectionArchiveRows(row(6, syncTestSpace, syncTestOwner, "live"), remove, row(8, syncTestOtherSpace, syncTestOther, "new")), nil); err != nil {
		t.Fatal(err)
	}
	projectionArchiveWait(t, ctx, func() bool { cursor, err := app.projectionCursor(ctx); return err == nil && cursor == 8 })
	if syncTestVisible(t, app, syncTestOwner) != 0 || syncTestVisible(t, app, syncTestOther) != 0 {
		t.Fatal("normal live updates bypassed the global rebuild pause")
	}
	sealed, err := jetstream.Subscribe(target.String(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly(), jetstream.WithCollection(syncTestCollection), jetstream.WithRawRecords())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := sealed.Close(); err != nil {
			t.Error(err)
		}
	}()
	for _, err := range sealed.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
	}
	if sealed.Stats().PlannedThrough >= 8 {
		t.Fatal("fixture did not leave new writes in the active unsealed segment")
	}
	close(release)
	projectionArchiveWait(t, ctx, func() bool { rebuilding, err := app.projectionRebuilding(ctx); return err == nil && !rebuilding })
	waitRebuild()
	if syncTestVisible(t, app, syncTestOwner) != 2 || syncTestVisible(t, app, syncTestOther) != 2 || syncTestCount(t, app, "SELECT COUNT(*) FROM posts WHERE rkey='remove'") != 0 {
		t.Fatal("full replay omitted unsealed writes, restored a delete or lost another feed")
	}
}
