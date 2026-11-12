package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/spaces/lthash"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/space-sync/jetstream"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/bluesky-social/space-sync/jetstream/segment"
	"github.com/ipfs/go-cid"
)

// testSource supplies only the archive lifecycle seam; the exercised network,
// MAC/index verification, staged rows, Pebble and ledger are production.
// Sources that start a Manager must close it before the archive closes its store.
type testSource struct {
	start     func(*archive.State) error
	bootstrap func(context.Context, *archive.Sink) error
	run       func(context.Context, *archive.Sink) error
	close     func() error
}

func (s testSource) Start(_ context.Context, state *archive.State) error { return s.start(state) }
func (s testSource) Bootstrap(ctx context.Context, sink *archive.Sink) error {
	return s.bootstrap(ctx, sink)
}
func (s testSource) CatchUp(context.Context, *archive.Sink) error { return nil }
func (s testSource) Run(ctx context.Context, sink *archive.Sink) error {
	if s.run != nil {
		return s.run(ctx, sink)
	}
	<-ctx.Done()
	return ctx.Err()
}
func (s testSource) Close() error {
	if s.close != nil {
		return s.close()
	}
	return nil
}

func TestOpaqueSplitOpsSparseValuesRepairAndDurableReceipts(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"incremental", "newer-final-value-repairs", "truncated-repair-keeps-head-and-receipt"} {
		t.Run(mode, func(t *testing.T) {
			ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "board")
			did := syntax.DID("did:web:writer.example")
			signer, err := atcrypto.GeneratePrivateKeyP256()
			if err != nil {
				t.Fatal(err)
			}
			collection := syntax.NSID("com.example.record")
			path := collection.String() + "/same"
			value := func(n int64) ([]byte, json.RawMessage, cid.Cid) {
				data, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "value": n})
				if err != nil {
					t.Fatal(err)
				}
				raw, err := json.Marshal(map[string]any{"$type": "com.example.record", "value": n})
				if err != nil {
					t.Fatal(err)
				}
				return data, raw, fixtureCID(t, data, cid.DagCBOR)
			}
			initial, _, c0 := value(0)
			_, _, c1 := value(1)
			_, raw2, c2 := value(2)
			final, raw3, c3 := value(3)
			repaired, raw4, c4 := value(4)
			initialCAR, initialRev := snapshotFixture(t, ref, did, signer, []fixtureRecord{{collection, "same", initial}})
			rev2 := syntax.NewTIDFromInteger(2345)
			rev3 := syntax.NewTIDFromInteger(3456)
			rev4 := syntax.NewTIDFromInteger(4567)
			hash := lthash.New()
			hash.Add([]byte(path + "/" + c3.String()))
			terminal, err := spaces.NewCommit(hash.Sum256(), rev3, ref, did)
			if err != nil {
				t.Fatal(err)
			}
			// Repair STAR has a newer genuine head, not record content attached to c3.
			repairCAR, _ := snapshotFixtureAt(t, ref, did, signer, []fixtureRecord{{collection, "same", repaired}}, rev4)
			var phase atomic.Int32
			var pages atomic.Int32
			var fetchedFinal atomic.Int32
			w := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
				switch request.URL.Path {
				case "/xrpc/com.atproto.space.getRepo":
					payload := initialCAR
					if phase.Load() > 0 && mode != "incremental" {
						payload = repairCAR
						if mode == "truncated-repair-keeps-head-and-receipt" {
							payload = append(bytes.Clone(payload), 0x80)
						}
					}
					if _, err := response.Write(payload); err != nil {
						t.Error(err)
					}
				case "/xrpc/com.atproto.space.listRepoOps":
					page := pages.Add(1)
					query := request.URL.Query()
					if page == 1 {
						if query.Get("since") != initialRev || query.Has("cursor") {
							t.Error("first oplog request lost verified since")
						}
					} else {
						if query.Has("since") || query.Get("cursor") != fmt.Sprintf("opaque:batch/%d", page) {
							t.Error("opaque transport cursor was not preserved or won over since")
						}
					}
					op := func(rev syntax.TID, rkey string, current, prev *cid.Cid, raw json.RawMessage) map[string]any {
						var cidValue, prevValue any
						if current != nil {
							cidValue = current.String()
						}
						if prev != nil {
							prevValue = prev.String()
						}
						entry := map[string]any{"rev": rev.String(), "collection": collection.String(), "rkey": rkey, "cid": cidValue, "prev": prevValue}
						if raw != nil {
							entry["value"] = raw
						}
						return entry
					}
					payload := map[string]any{}
					switch page {
					case 1:
						payload["ops"] = []any{op(rev2, "same", &c1, &c0, nil)}
						payload["cursor"] = "opaque:batch/2"
					case 2:
						payload["ops"] = []any{op(rev2, "temporary", &c2, nil, raw2)}
						payload["cursor"] = "opaque:batch/3"
					case 3:
						payload["ops"] = []any{op(rev3, "same", &c3, &c1, nil)}
						payload["cursor"] = "opaque:batch/4"
					case 4:
						payload["ops"] = []any{op(rev3, "temporary", nil, &c2, nil)}
						payload["commit"] = terminal
					default:
						t.Error("oplog refetched outside terminal fence")
						response.WriteHeader(500)
						return
					}
					if err := json.NewEncoder(response).Encode(payload); err != nil {
						t.Error(err)
					}
				case "/xrpc/com.atproto.space.getRecord":
					fetchedFinal.Add(1)
					returnedCID, raw := c3, raw3
					if mode != "incremental" {
						returnedCID, raw = c4, raw4
					}
					if err := json.NewEncoder(response).Encode(map[string]any{"uri": syntax.NewSpaceURI(ref, did, collection, "same").String(), "cid": returnedCID.String(), "value": raw}); err != nil {
						t.Error(err)
					}
				default:
					t.Errorf("unexpected source request: %s", request.URL.Path)
					response.WriteHeader(404)
				}
			}))
			w.manager.opts.Diagnostics = io.Discard
			receiptKey := []byte(spacePrefix(ref) + "receipt/oplog-regression")
			source := testSource{start: func(state *archive.State) error { w.manager.state = state; return nil }, bootstrap: func(ctx context.Context, sink *archive.Sink) error {
				if err := w.refresh(ctx, sink, did, nil); err != nil {
					return err
				}
				if err := sink.State().Journal([]archive.Mutation{{Key: receiptKey, Value: []byte("verified authority hint")}}); err != nil {
					return err
				}
				phase.Store(1)
				refreshErr := w.refresh(ctx, sink, did, []archive.Mutation{{Key: receiptKey, Delete: true}})
				head, err := w.head(did)
				if err != nil {
					return err
				}
				_, pending, err := sink.State().Get(receiptKey)
				if err != nil {
					return err
				}
				expectedRev := rev3.String()
				expectedCID := c3
				if mode == "newer-final-value-repairs" {
					expectedRev = rev4.String()
					expectedCID = c4
				}
				if mode == "truncated-repair-keeps-head-and-receipt" {
					if refreshErr == nil || head.Rev != initialRev || !pending {
						return errors.New("partial repair published/checkpointed data or consumed durable receipt")
					}
					expectedCID = c0
				} else if refreshErr != nil || head.Rev != expectedRev || pending {
					return fmt.Errorf("verified terminal transaction did not apply atomically: %v head=%s pending=%t", refreshErr, head.Rev, pending)
				}
				stored, exists, err := sink.State().Get([]byte(repoPrefix(ref, did) + "index/" + path))
				if err != nil {
					return err
				}
				if !exists || !bytes.Equal(stored, expectedCID.Bytes()) {
					return errors.New("durable index does not match verified final CID")
				}
				_, temporary, err := sink.State().Get([]byte(repoPrefix(ref, did) + "index/" + collection.String() + "/temporary"))
				if err != nil {
					return err
				}
				if temporary {
					return errors.New("nil-CID delete left temporary record in applied index")
				}
				return nil
			}}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			runtime, err := archive.New(archive.Config{DataDir: w.manager.opts.DataDir, Listener: listener, Upstream: source, ShutdownTimeout: 5 * time.Second})
			if err != nil {
				_ = listener.Close()
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- runtime.Run(ctx) }()
			defer func() {
				cancel()
				if err := runtime.Close(); err != nil {
					t.Error(err)
				}
				<-done
			}()
			if err := runtime.WaitReady(ctx); err != nil {
				t.Fatal(err)
			}
			if pages.Load() != 4 || fetchedFinal.Load() != 1 {
				t.Fatalf("split/sparse operation path not exercised: pages=%d finalFetches=%d", pages.Load(), fetchedFinal.Load())
			}
			// Consume the actual engine with the standard client. Superseded c1/c2
			// must never be manufactured as ledger values; failed repair retains c0.
			client, err := jetstream.Subscribe("http://"+listener.Addr().String(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly(), jetstream.WithHTTPClient(DefaultHTTPClient(true)))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.Close() }()
			found := false
			for batch, err := range client.Events(ctx) {
				if err != nil {
					t.Fatal(err)
				}
				for _, event := range batch.Events() {
					if event.Commit == nil || event.Commit.Operation == jetstream.OpDelete {
						continue
					}
					if event.Space != ref.String() || event.DID != did.String() {
						t.Fatal("space/author lost by standard replay")
					}
					if bytes.Equal(event.Commit.RecordCBOR, final) && mode == "incremental" {
						found = true
					}
					if bytes.Equal(event.Commit.RecordCBOR, repaired) && mode == "newer-final-value-repairs" {
						found = true
					}
					if bytes.Equal(event.Commit.RecordCBOR, initial) && mode == "truncated-repair-keeps-head-and-receipt" {
						found = true
					}
					if event.Commit.CID == c1.String() || event.Commit.CID == c2.String() {
						t.Fatal("fabricated superseded history escaped staging")
					}
				}
			}
			if !found {
				t.Fatal("standard client did not receive verified final materialization")
			}
		})
	}
}

func TestSignedDeleteRecreateCompactsOriginalWithinSpace(t *testing.T) {
	t.Parallel()

	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "recreated")
	otherRef := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "untouched")
	did := syntax.DID("did:web:writer.example")
	collection := syntax.NSID("com.example.record")
	path := collection.String() + "/same"
	signer, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	value := func(n int64) ([]byte, json.RawMessage, cid.Cid) {
		data, err := atdata.MarshalCBOR(map[string]any{"$type": collection.String(), "value": n})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(map[string]any{"$type": collection.String(), "value": n})
		if err != nil {
			t.Fatal(err)
		}
		return data, raw, fixtureCID(t, data, cid.DagCBOR)
	}
	original, _, oldCID := value(0)
	recreated, rawNew, newCID := value(1)
	_, _, temporaryCID := value(2)
	untouched, _, otherCID := value(3)
	initialCAR, initialRev := snapshotFixture(t, ref, did, signer, []fixtureRecord{{collection, "same", original}})
	otherCAR, _ := snapshotFixture(t, otherRef, did, signer, []fixtureRecord{{collection, "same", untouched}})
	deleteRev := syntax.NewTIDFromInteger(2345)
	createRev := syntax.NewTIDFromInteger(3456)
	headRev := syntax.NewTIDFromInteger(4567)
	hash := lthash.New()
	hash.Add([]byte(path + "/" + newCID.String()))
	terminal, err := spaces.NewCommit(hash.Sum256(), headRev, ref, did)
	if err != nil {
		t.Fatal(err)
	}
	var pages, snapshots, fetchedFinal atomic.Int32
	op := func(rev syntax.TID, rkey string, current, previous *cid.Cid) map[string]any {
		var currentValue, previousValue any
		if current != nil {
			currentValue = current.String()
		}
		if previous != nil {
			previousValue = previous.String()
		}
		return map[string]any{"rev": rev.String(), "collection": collection.String(), "rkey": rkey, "cid": currentValue, "prev": previousValue}
	}
	w := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/xrpc/com.atproto.space.getRepo":
			snapshots.Add(1)
			if _, err := response.Write(initialCAR); err != nil {
				t.Error(err)
			}
		case "/xrpc/com.atproto.space.listRepoOps":
			page := pages.Add(1)
			query := request.URL.Query()
			if page == 1 {
				if query.Get("since") != initialRev || query.Has("cursor") {
					t.Error("delete/recreate request lost verified since")
				}
			} else if query.Has("since") || query.Get("cursor") != fmt.Sprintf("opaque:delete/recreate/%d", page) {
				t.Error("delete/recreate request lost opaque transport cursor")
			}
			payload := map[string]any{}
			switch page {
			case 1:
				payload["ops"] = []any{op(deleteRev, "same", nil, &oldCID)}
				payload["cursor"] = "opaque:delete/recreate/2"
			case 2:
				// Split the same revision across pages; this superseded value
				// is unavailable and must not become fabricated authored history.
				payload["ops"] = []any{op(deleteRev, "temporary", &temporaryCID, nil)}
				payload["cursor"] = "opaque:delete/recreate/3"
			case 3:
				payload["ops"] = []any{op(createRev, "same", &newCID, nil)}
				payload["cursor"] = "opaque:delete/recreate/4"
			case 4:
				payload["ops"] = []any{op(createRev, "temporary", nil, &temporaryCID)}
				payload["commit"] = terminal
			default:
				t.Error("delete/recreate oplog refetched past terminal fence")
				response.WriteHeader(http.StatusInternalServerError)
				return
			}
			if err := json.NewEncoder(response).Encode(payload); err != nil {
				t.Error(err)
			}
		case "/xrpc/com.atproto.space.getRecord":
			fetchedFinal.Add(1)
			if request.URL.Query().Get("rkey") != "same" {
				t.Error("superseded sparse value was fetched")
			}
			if err := json.NewEncoder(response).Encode(map[string]any{"uri": syntax.NewSpaceURI(ref, did, collection, "same").String(), "cid": newCID.String(), "value": rawNew}); err != nil {
				t.Error(err)
			}
		default:
			t.Errorf("unexpected delete/recreate source request: %s", request.URL.Path)
			response.WriteHeader(http.StatusNotFound)
		}
	}))
	other := fixtureWorker(t, otherRef, did, signer, http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/xrpc/com.atproto.space.getRepo" {
			t.Errorf("untouched space received incremental request: %s", request.URL.Path)
			response.WriteHeader(http.StatusNotFound)
			return
		}
		if _, err := response.Write(otherCAR); err != nil {
			t.Error(err)
		}
	}))
	other.manager.opts.DataDir = w.manager.opts.DataDir
	source := testSource{start: func(state *archive.State) error {
		w.manager.state, other.manager.state = state, state
		return nil
	}, bootstrap: func(ctx context.Context, sink *archive.Sink) error {
		if err := w.refresh(ctx, sink, did, nil); err != nil {
			return err
		}
		if err := other.refresh(ctx, sink, did, nil); err != nil {
			return err
		}
		if err := w.refresh(ctx, sink, did, nil); err != nil {
			return err
		}
		head, err := w.head(did)
		if err != nil {
			return err
		}
		if head == nil || head.Rev != headRev.String() || head.Hash != hash.Sum256() {
			return errors.New("delete/recreate failed to advance authenticated terminal head")
		}
		lanes := lthash.Load(head.Lanes)
		if lanes.Sum256() != hash.Sum256() {
			return errors.New("delete/recreate durable hash lanes differ from terminal head")
		}
		for _, expected := range []struct {
			ref syntax.SpaceRef
			cid cid.Cid
		}{{ref, newCID}, {otherRef, otherCID}} {
			stored, exists, err := sink.State().Get([]byte(repoPrefix(expected.ref, did) + "index/" + path))
			if err != nil {
				return err
			}
			if !exists || !bytes.Equal(stored, expected.cid.Bytes()) {
				return fmt.Errorf("delete/recreate corrupted durable index for %s", expected.ref)
			}
		}
		_, temporary, err := sink.State().Get([]byte(repoPrefix(ref, did) + "index/" + collection.String() + "/temporary"))
		if err != nil {
			return err
		}
		if temporary {
			return errors.New("superseded sparse operation remained in verified index")
		}
		return nil
	}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := archive.New(archive.Config{DataDir: w.manager.opts.DataDir, Listener: listener, Upstream: source, MaxEventsPerBlock: 2, ShutdownTimeout: 5 * time.Second, LogOutput: io.Discard})
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runtime.Run(ctx) }()
	defer func() {
		cancel()
		if err := runtime.Close(); err != nil {
			t.Error(err)
		}
		<-done
	}()
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if snapshots.Load() != 1 || pages.Load() != 4 || fetchedFinal.Load() != 1 {
		t.Fatalf("signed split/sparse incremental path not exercised: snapshots=%d pages=%d fetches=%d", snapshots.Load(), pages.Load(), fetchedFinal.Load())
	}
	// Read the actual post-startup-compaction segment artifacts, not just
	// the serving filter: the original CBOR/CID must be physically absent.
	files, err := filepath.Glob(filepath.Join(w.manager.opts.DataDir, "segments", "*.jss"))
	if err != nil {
		t.Fatal(err)
	}
	var materializedNew, materializedOther int
	inspect := func(rows []segment.Event) error {
		for _, row := range rows {
			if !row.Kind.IsMaterialization() {
				continue
			}
			actualCID := fixtureCID(t, row.Payload, cid.DagCBOR)
			if bytes.Equal(row.Payload, original) || actualCID.Equals(oldCID) {
				t.Error("physical compaction retained original deleted CBOR/CID")
			}
			if row.DID != did.String() || row.Collection != collection.String() || row.Rkey != "same" {
				t.Error("compaction retained fabricated history or lost original record identity")
			}
			if row.Space == ref.String() && bytes.Equal(row.Payload, recreated) && actualCID.Equals(newCID) {
				materializedNew++
			}
			if row.Space == otherRef.String() && bytes.Equal(row.Payload, untouched) && actualCID.Equals(otherCID) {
				materializedOther++
			}
		}
		return nil
	}
	for _, file := range files {
		reader, err := segment.Open(segment.ReaderConfig{Path: file})
		if errors.Is(err, segment.ErrActiveSegment) {
			if err := segment.WalkActive(file, inspect); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		for block := range reader.Blocks() {
			rows, err := reader.DecodeBlock(block)
			if err != nil {
				_ = reader.Close()
				t.Fatal(err)
			}
			if err := inspect(rows); err != nil {
				_ = reader.Close()
				t.Fatal(err)
			}
		}
		if err := reader.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if materializedNew != 1 || materializedOther != 1 {
		t.Errorf("namespace-qualified compaction lost materializations: recreated=%d untouched=%d", materializedNew, materializedOther)
	}
	client, err := jetstream.Subscribe("http://"+listener.Addr().String(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly(), jetstream.WithHTTPClient(DefaultHTTPClient(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	var deleted, created, otherSeen bool
	for batch, err := range client.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range batch.Events() {
			if event.Commit == nil {
				continue
			}
			commit := event.Commit
			if event.DID != did.String() || commit.Collection != collection.String() {
				t.Fatal("standard replay lost original author/collection")
			}
			if commit.CID == oldCID.String() || commit.CID == temporaryCID.String() {
				t.Error("standard replay served deleted or fabricated sparse history")
			}
			if event.Space == ref.String() && commit.Rkey == "same" {
				switch commit.Operation {
				case jetstream.OpDelete:
					if deleted || created || commit.Rev != deleteRev.String() || commit.CID != "" || len(commit.RecordCBOR) != 0 {
						t.Error("genuine deletion lost revision, order, or payload-free identity")
					}
					deleted = true
				case jetstream.OpCreate:
					if created || !deleted || commit.Rev != createRev.String() || commit.CID != newCID.String() || !bytes.Equal(commit.RecordCBOR, recreated) {
						t.Error("recreation fabricated operation/revision or lost original CBOR/CID")
					}
					created = true
				default:
					t.Error("genuine recreation was rewritten into an authored update")
				}
			} else if event.Space == otherRef.String() && commit.Rkey == "same" {
				if otherSeen || commit.CID != otherCID.String() || !bytes.Equal(commit.RecordCBOR, untouched) {
					t.Error("identical path in untouched namespace was superseded")
				}
				otherSeen = true
			} else if event.Space != ref.String() || commit.Rkey != "temporary" || commit.Operation != jetstream.OpDelete || commit.Rev != createRev.String() {
				t.Error("standard replay manufactured unrelated operation history")
			}
		}
	}
	if !deleted || !created || !otherSeen {
		t.Errorf("standard replay omitted genuine scoped operations: deleted=%t recreated=%t untouched=%t", deleted, created, otherSeen)
	}
}
