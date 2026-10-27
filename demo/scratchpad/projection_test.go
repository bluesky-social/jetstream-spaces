package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"iter"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
	jetstream "github.com/bluesky-social/jetstream"
	"github.com/bluesky-social/jetstream/archive"
	"github.com/bluesky-social/jetstream/segment"
	spacesyncapi "github.com/bluesky-social/space-sync/api/spacesync"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
)

const testOwner = "did:web:alice.example"
const testOther = "did:web:bob.example"
const testSpace = "at://did:web:alice.example/space/app.example.scratchpad/self"
const testOtherSpace = "at://did:web:bob.example/space/app.example.scratchpad/self"
const testCollection = "app.example.note"

func projectionTestApp(t *testing.T, sourceURL string) *App {
	t.Helper()
	cfg := Config{PDSURL: "https://pds.example", PublicURL: "https://app.example", OAuthClientMode: "public",
		SpaceType: "app.example.scratchpad", Collection: testCollection, SyncURL: sourceURL, DataDir: t.TempDir()}
	store, err := openStore(cfg.DataDir)
	if err != nil {
		t.Fatal(err)
	}
	app := &App{cfg: cfg, store: store, syncClient: &http.Client{Timeout: 5 * time.Second}}
	t.Cleanup(func() { _ = app.store.Close() })
	if err := store.bindConfig(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	return app
}

func noteEvent(t *testing.T, seq uint64, space, owner, text string) jetstream.Event {
	t.Helper()
	blob, err := (cid.Prefix{Version: 1, Codec: cid.Raw, MhType: multihash.SHA2_256, MhLength: 32}).Sum([]byte(text))
	if err != nil {
		t.Fatal(err)
	}
	value := map[string]any{"$type": testCollection, "body": atdata.Blob{Ref: atdata.CIDLink(blob), MimeType: "text/plain", Size: int64(len(text))}, "updatedAt": "2026-10-26T00:00:00Z"}
	raw, err := atdata.MarshalCBOR(value)
	if err != nil {
		t.Fatal(err)
	}
	record, err := (cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 32}).Sum(raw)
	if err != nil {
		t.Fatal(err)
	}
	return jetstream.Event{Seq: seq, Space: space, DID: owner, Kind: jetstream.KindCommit,
		Commit: &jetstream.Commit{Operation: jetstream.OpUpdate, Collection: testCollection, Rkey: noteKey, CID: record.String(), RecordCBOR: raw}}
}

func TestProjectionCheckpointAndInvalidReplacement(t *testing.T) {
	app := projectionTestApp(t, "http://127.0.0.1:3004")
	space := ManagedSpace{Space: testSpace, Owner: testOwner}
	if err := app.store.registerSpace(t.Context(), space); err != nil {
		t.Fatal(err)
	}
	first := noteEvent(t, 1, testSpace, testOwner, "first note")
	if err := app.applyProjectionEvent(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	if _, err := app.store.DB.Exec(`CREATE TRIGGER stop_cursor BEFORE UPDATE OF cursor ON checkpoint BEGIN SELECT RAISE(FAIL,'blocked'); END;`); err != nil {
		t.Fatal(err)
	}
	second := noteEvent(t, 2, testSpace, testOwner, "replacement")
	if err := app.applyProjectionEvent(t.Context(), second); err == nil {
		t.Fatal("failed checkpoint accepted a record change")
	}
	note, exists, invalid, _, err := app.localNote(t.Context(), space)
	if err != nil || !exists || invalid || note.CID != first.Commit.CID {
		t.Fatalf("failed checkpoint changed the note: %+v %v", note, err)
	}
	cursor, _, _, err := app.projectionCheckpoint(t.Context())
	if err != nil || cursor != 1 {
		t.Fatalf("failed checkpoint advanced: %d %v", cursor, err)
	}
	if _, err := app.store.DB.Exec("DROP TRIGGER stop_cursor"); err != nil {
		t.Fatal(err)
	}
	if err := app.applyProjectionEvent(t.Context(), second); err != nil {
		t.Fatal(err)
	}
	malformed := noteEvent(t, 3, testSpace, testOwner, "bad replacement")
	malformed.Commit.RecordCBOR = []byte{0xa0}
	c, err := (cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 32}).Sum(malformed.Commit.RecordCBOR)
	if err != nil {
		t.Fatal(err)
	}
	malformed.Commit.CID = c.String()
	if err := app.applyProjectionEvent(t.Context(), malformed); err != nil {
		t.Fatal(err)
	}
	_, exists, invalid, _, err = app.localNote(t.Context(), space)
	if err != nil || exists || !invalid {
		t.Fatalf("invalid replacement looked like an empty or old note: exists=%v invalid=%v err=%v", exists, invalid, err)
	}
	if err := app.applyProjectionEvent(t.Context(), second); err != nil {
		t.Fatal(err)
	}
	_, exists, invalid, _, err = app.localNote(t.Context(), space)
	if err != nil || exists || !invalid {
		t.Fatal("a duplicate older event restored the invalidated note")
	}
}

func TestInitialReadinessRequiresCommittedZeroCoverageAndCurrentProof(t *testing.T) {
	app := projectionTestApp(t, "http://127.0.0.1:3004")
	space := ManagedSpace{Space: testSpace, Owner: testOwner}
	if err := app.store.registerSpace(t.Context(), space); err != nil {
		t.Fatal(err)
	}
	if _, err := app.store.DB.Exec("UPDATE checkpoint SET archive_id='archive'; INSERT INTO space_imports(space,token,through_seq) VALUES(?,'generation',0)", testSpace); err != nil {
		t.Fatal(err)
	}
	app.syncState.Connected = true
	if ready, err := app.projectionReady(t.Context(), space); err != nil || ready {
		t.Fatal("websocket connection was treated as import completion")
	}
	app.syncState.CaughtUp = true
	if ready, err := app.projectionReady(t.Context(), space); err != nil || ready {
		t.Fatal("unfinished catalogue recovery allowed the editor")
	}
	_, _, token, err := app.projectionCheckpoint(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if published, err := app.publishProjectionRebuild(t.Context(), token, 0); err != nil || !published {
		t.Fatalf("empty archive could not complete recovery: %v %v", published, err)
	}
	if ready, err := app.projectionReady(t.Context(), space); err != nil || !ready {
		t.Fatalf("proven empty import did not become ready: %v %v", ready, err)
	}
	if _, err := app.store.DB.Exec("UPDATE space_imports SET through_seq=9"); err != nil {
		t.Fatal(err)
	}
	if err := app.applyProjectionCoverage(t.Context(), 8); err != nil {
		t.Fatal(err)
	}
	if ready, err := app.projectionReady(t.Context(), space); err != nil || ready {
		t.Fatal("coverage short of the source fence allowed editing")
	}
	if err := app.applyProjectionCoverage(t.Context(), 9); err != nil {
		t.Fatal(err)
	}
	if ready, err := app.projectionReady(t.Context(), space); err != nil || !ready {
		t.Fatal("committed source coverage did not allow editing")
	}
	if err := app.store.bindConfig(t.Context(), app.cfg); err != nil {
		t.Fatal(err)
	}
	if ready, err := app.projectionReady(t.Context(), space); err != nil || ready {
		t.Fatal("restart reused a stale daemon-generation proof")
	}
}

func TestEnrollmentRecoversRowsAlreadyPassedBySharedConsumer(t *testing.T) {
	app := projectionTestApp(t, "http://127.0.0.1:3004")
	event := noteEvent(t, 1, testSpace, testOwner, "already archived")
	if err := app.applyProjectionEvent(t.Context(), event); err != nil {
		t.Fatal(err)
	}
	if err := app.applyProjectionCoverage(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	space := ManagedSpace{Space: testSpace, Owner: testOwner}
	if err := app.store.registerSpace(t.Context(), space); err != nil {
		t.Fatal(err)
	}
	_, _, firstToken, err := app.projectionCheckpoint(t.Context())
	if err != nil || firstToken == 0 {
		t.Fatal("late enrollment did not request recovery")
	}
	if err := app.store.registerSpace(t.Context(), ManagedSpace{Space: testOtherSpace, Owner: testOther}); err != nil {
		t.Fatal(err)
	}
	_, _, currentToken, err := app.projectionCheckpoint(t.Context())
	if err != nil || currentToken == firstToken {
		t.Fatal("new enrollment did not invalidate an in-flight recovery")
	}
	if _, err := app.publishProjectionRebuild(t.Context(), firstToken, 1); !errors.Is(err, errRebuildChanged) {
		t.Fatalf("stale recovery generation published: %v", err)
	}
	tx, err := app.store.DB.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.foldProjection(t.Context(), tx, true, event); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if published, err := app.publishProjectionRebuild(t.Context(), currentToken, 1); err != nil || !published {
		t.Fatalf("current recovery failed: %v %v", published, err)
	}
	note, exists, invalid, _, err := app.localNote(t.Context(), space)
	if err != nil || !exists || invalid || note.CID != event.Commit.CID {
		t.Fatalf("historical note was lost during enrollment: %+v %v", note, err)
	}
}

type scratchpadArchiveSource struct {
	initial []segment.Event
	spaces  []string
	through atomic.Uint64
	sink    chan *archive.Sink
}

func (s *scratchpadArchiveSource) Start(context.Context, *archive.State) error { return nil }
func (s *scratchpadArchiveSource) Bootstrap(ctx context.Context, sink *archive.Sink) error {
	through, err := sink.Apply(ctx, archiveRows(s.initial...), nil)
	if err != nil {
		return err
	}
	if err := sink.Flush(ctx); err != nil {
		return err
	}
	s.through.Store(through)
	return nil
}
func (s *scratchpadArchiveSource) CatchUp(context.Context, *archive.Sink) error { return nil }
func (s *scratchpadArchiveSource) Run(ctx context.Context, sink *archive.Sink) error {
	s.sink <- sink
	<-ctx.Done()
	return ctx.Err()
}
func (s *scratchpadArchiveSource) Close() error { return nil }
func (s *scratchpadArchiveSource) status(w http.ResponseWriter, _ *http.Request) {
	id, token, through := "scratchpad-test-archive", "runtime-generation", strconv.FormatUint(s.through.Load(), 10)
	output := spacesyncapi.SpacesyncGetStatus_Output{ArchiveId: &id, Phase: "steady", Sources: []spacesyncapi.SpacesyncGetStatus_Source{}}
	for _, space := range s.spaces {
		output.Sources = append(output.Sources, spacesyncapi.SpacesyncGetStatus_Source{Space: space, Complete: true, InitialImportThrough: &through, InitialImportToken: &token})
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(output); err != nil {
		panic(err)
	}
}

func archiveRows(rows ...segment.Event) iter.Seq2[segment.Event, error] {
	return func(yield func(segment.Event, error) bool) {
		for _, row := range rows {
			if !yield(row, nil) {
				return
			}
		}
	}
}

func testArchive(t *testing.T, ctx context.Context, initial ...segment.Event) (*archive.Runtime, *archive.Sink) {
	t.Helper()
	source := &scratchpadArchiveSource{initial: initial, spaces: []string{testSpace}, sink: make(chan *archive.Sink, 1)}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := archive.New(archive.Config{DataDir: t.TempDir(), Listener: listener, Upstream: source,
		Routes:    []archive.Route{{Pattern: "/xrpc/network.bsky.spacesync.getStatus", Handler: http.HandlerFunc(source.status)}},
		LogOutput: io.Discard, ShutdownTimeout: 3 * time.Second, DurabilityInterval: 10 * time.Millisecond,
		MaxEventsPerBlock: 2, MaxSegmentBytes: 1 << 30})
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- runtime.Run(runCtx) }()
	t.Cleanup(func() {
		stop()
		if err := runtime.Close(); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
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

func accountEvent(t *testing.T, active bool) segment.Event {
	t.Helper()
	value := map[string]any{"did": testOwner, "active": active, "seq": int64(42), "time": "2026-10-26T00:00:00Z"}
	if !active {
		value["status"] = "deactivated"
	}
	raw, err := atdata.MarshalCBOR(value)
	if err != nil {
		t.Fatal(err)
	}
	return segment.Event{Kind: segment.KindAccount, DID: testOwner, Payload: raw, WitnessedAt: time.Now().UnixMicro()}
}

func waitFor(t *testing.T, ctx context.Context, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatal("scratchpad did not reach the expected state: ", ctx.Err())
		case <-ticker.C:
		}
	}
}

func startProjection(t *testing.T, app *App, parent context.Context) func() {
	t.Helper()
	ctx, stop := context.WithCancel(parent)
	done := make(chan error, 1)
	go func() { done <- app.runProjection(ctx) }()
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

func TestRealArchiveRecoversAHiddenNoteAfterRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	note := noteEvent(t, 1, testSpace, testOwner, "retained private text")
	runtime, sink := testArchive(t, ctx, segment.Event{Kind: segment.KindCreate, Space: testSpace, DID: testOwner,
		Collection: testCollection, Rkey: noteKey, Rev: "3l54abcde2222", Payload: note.Commit.RecordCBOR, WitnessedAt: time.Now().UnixMicro()}, accountEvent(t, false))
	app := projectionTestApp(t, "http://"+runtime.Addr())
	space := ManagedSpace{Space: testSpace, Owner: testOwner}
	if err := app.store.registerSpace(ctx, space); err != nil {
		t.Fatal(err)
	}
	stop := startProjection(t, app, ctx)
	waitFor(t, ctx, func() bool {
		cursor, covered, _, err := app.projectionCheckpoint(ctx)
		return err == nil && max(cursor, covered) >= 2
	})
	app.policyMu.RLock()
	ready, err := app.projectionReady(ctx, space)
	app.policyMu.RUnlock()
	if err != nil || ready {
		t.Fatal("inactive author was exposed")
	}
	stop()
	if err := app.store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := openStore(app.cfg.DataDir)
	if err != nil {
		t.Fatal(err)
	}
	app.store = store
	if err := store.bindConfig(ctx, app.cfg); err != nil {
		t.Fatal(err)
	}
	stop = startProjection(t, app, ctx)
	if _, err := sink.Apply(ctx, archiveRows(accountEvent(t, true)), nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, func() bool {
		app.policyMu.RLock()
		defer app.policyMu.RUnlock()
		ready, err := app.projectionReady(ctx, space)
		if err != nil || !ready {
			return false
		}
		current, exists, invalid, _, err := app.localNote(ctx, space)
		return err == nil && exists && !invalid && current.CID == note.Commit.CID
	})
	stop()
}

func TestRealEmptyArchiveUnlocksOnlyAfterProgress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	runtime, _ := testArchive(t, ctx)
	app := projectionTestApp(t, "http://"+runtime.Addr())
	space := ManagedSpace{Space: testSpace, Owner: testOwner}
	if err := app.store.registerSpace(ctx, space); err != nil {
		t.Fatal(err)
	}
	stop := startProjection(t, app, ctx)
	waitFor(t, ctx, func() bool {
		app.policyMu.RLock()
		defer app.policyMu.RUnlock()
		ready, err := app.projectionReady(ctx, space)
		return err == nil && ready
	})
	_, exists, invalid, _, err := app.localNote(ctx, space)
	if err != nil || exists || invalid {
		t.Fatalf("empty archive invented a note: %v %v %v", exists, invalid, err)
	}
	stop()
}
