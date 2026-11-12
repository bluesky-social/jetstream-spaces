package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	jetstream "github.com/bluesky-social/space-sync/jetstream"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/bluesky-social/space-sync/jetstream/segment"
	"github.com/ipfs/go-cid"
)

// Lifecycle receipts, durable account application, archive downloads and both
// standard replay paths are real. The two authors share a block so hiding A
// cannot be implemented by making B's segment unavailable.
func TestAccountDeactivationHidesConsumerBytesReversiblyAcrossRestart(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	a := accountFixtureRecord(t, "did:web:deactivated.example")
	b := accountFixtureRecord(t, "did:web:retained.example")
	dir := t.TempDir()
	m := accountFixtureManager(t, identity.NewMockDirectory(), "http://127.0.0.1:1", dir)
	runtime, sink, stop := launchWithdrawalRuntime(t, ctx, dir, nil, testSource{
		start: func(state *archive.State) error { m.state = state; return m.loadAccountCursors() },
		bootstrap: func(ctx context.Context, sink *archive.Sink) error {
			// B's earlier seq is a genuine live-resume anchor, not a fabricated
			// cursor. A remains above it and must be filtered on cold live replay.
			_, err := sink.Apply(ctx, events(b, a), nil)
			return err
		},
	})
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	name, block, aSeq, anchor := deactivationSharedArtifact(t, ctx, runtime, a, b)
	a.Seq, b.Seq = aSeq, anchor

	check := func(phase string, visible bool) {
		t.Helper()
		t.Run(phase, func(t *testing.T) {
			t.Run("raw-segment", func(t *testing.T) {
				var rows []segment.Event
				for _, block := range deactivationDownloadSegment(t, ctx, runtime, name) {
					rows = append(rows, block...)
				}
				assertDeactivationArtifactRows(t, rows, a, b, visible)
			})
			t.Run("raw-block", func(t *testing.T) {
				body := deactivationDownload(t, ctx, runtime, "getBlock", url.Values{"segment": {name}, "blockIndex": {fmt.Sprint(block)}})
				rows, err := segment.DecodeBlockFrame(body)
				if err != nil {
					t.Fatal(err)
				}
				assertDeactivationArtifactRows(t, rows, a, b, visible)
			})
			t.Run("standard-snapshot", func(t *testing.T) {
				assertDeactivationClientRows(t, replayAccountFixture(t, ctx, runtime), a, b, visible)
			})
			t.Run("standard-live-resume", func(t *testing.T) {
				// A real B commit terminates the replay without sleeping or treating
				// a timeout as proof that no private A bytes were delivered.
				barrier := b
				barrier.Rkey = phase
				through, err := sink.Apply(ctx, events(barrier), nil)
				if err != nil {
					t.Fatal(err)
				}
				rows := deactivationLiveThrough(t, ctx, runtime, anchor, through)
				assertDeactivationClientRows(t, rows, a, b, visible)
				last := rows[len(rows)-1]
				if last.DID != b.DID || last.Commit == nil || last.Commit.Rkey != barrier.Rkey || !bytes.Equal(last.Commit.RecordCBOR, b.Payload) {
					t.Fatal("live replay did not deliver the unaffected author's exact barrier CBOR")
				}
			})
		})
	}

	// Warm whole-file, block, snapshot and encoded/decoded live caches before
	// changing visibility. Later requests reuse the original artifact identity.
	check("active", true)
	queueAccountReceipt(t, m, accountReceipt{Cursor: 1, TimeUS: time.Now().UnixMicro(), Account: jetstream.Account{DID: a.DID, Active: false, Status: "deactivated", Seq: 801, Time: "2026-10-08T00:00:00Z"}})
	if err := m.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	check("deactivated", false)

	stop()
	m = accountFixtureManager(t, identity.NewMockDirectory(), "http://127.0.0.1:1", dir)
	runtime, sink, stop = launchWithdrawalRuntime(t, ctx, dir, nil, testSource{
		start:     func(state *archive.State) error { m.state = state; return m.loadAccountCursors() },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	check("restarted-deactivated", false)

	queueAccountReceipt(t, m, accountReceipt{Cursor: 2, TimeUS: time.Now().UnixMicro(), Account: jetstream.Account{DID: a.DID, Active: true, Seq: 802, Time: "2026-10-08T00:00:01Z"}})
	if err := m.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	// No source refresh or replacement record is supplied. The original CBOR,
	// CID, namespace, revision and seq must return from retained canonical data.
	check("reactivated", true)
	stop()
}

func deactivationDownload(t *testing.T, ctx context.Context, runtime *archive.Runtime, method string, query url.Values) []byte {
	t.Helper()
	query.Set("protocolVersion", "2")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+runtime.Addr()+"/xrpc/network.bsky.jetstream.spaces."+method+"?"+query.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := DefaultHTTPClient(true).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("%s returned HTTP %d, hiding one author must not deny the unaffected author: %s", method, response.StatusCode, body)
	}
	return body
}

func deactivationDownloadSegment(t *testing.T, ctx context.Context, runtime *archive.Runtime, name string) [][]segment.Event {
	t.Helper()
	body := deactivationDownload(t, ctx, runtime, "getSegment", url.Values{"name": {name}})
	path := filepath.Join(t.TempDir(), "download.jss")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	reader, err := segment.Open(segment.ReaderConfig{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	var blocks [][]segment.Event
	for i := range reader.Blocks() {
		rows, err := reader.DecodeBlock(i)
		if err != nil {
			t.Fatal(err)
		}
		blocks = append(blocks, rows)
	}
	return blocks
}

func deactivationSharedArtifact(t *testing.T, ctx context.Context, runtime *archive.Runtime, a, b segment.Event) (string, int, uint64, uint64) {
	t.Helper()
	var inventory struct {
		Segments []struct {
			Name string `json:"name"`
		} `json:"segments"`
	}
	if err := json.Unmarshal(deactivationDownload(t, ctx, runtime, "listSegments", url.Values{}), &inventory); err != nil {
		t.Fatal(err)
	}
	for _, file := range inventory.Segments {
		for i, rows := range deactivationDownloadSegment(t, ctx, runtime, file.Name) {
			var aSeq, bSeq uint64
			for _, row := range rows {
				if row.Kind.IsMaterialization() && row.DID == a.DID && bytes.Equal(row.Payload, a.Payload) {
					aSeq = row.Seq
				}
				if row.Kind.IsMaterialization() && row.DID == b.DID && bytes.Equal(row.Payload, b.Payload) {
					bSeq = row.Seq
				}
			}
			if bSeq > 0 && aSeq > bSeq {
				return file.Name, i, aSeq, bSeq
			}
		}
	}
	t.Fatal("fixture did not seal both private authors in one downloadable block with B before A")
	return "", 0, 0, 0
}

func assertDeactivationArtifactRows(t *testing.T, rows []segment.Event, a, b segment.Event, visible bool) {
	t.Helper()
	seenA, seenB := 0, 0
	for _, row := range rows {
		if !row.Kind.IsMaterialization() {
			continue
		}
		var want segment.Event
		switch row.DID {
		case a.DID:
			seenA++
			want = a
		case b.DID:
			seenB++
			want = b
		default:
			t.Errorf("download introduced unrelated author %q", row.DID)
			continue
		}
		if row.Seq != want.Seq || row.Space != want.Space || row.Collection != want.Collection || row.Rkey != want.Rkey || row.Rev != want.Rev || !bytes.Equal(row.Payload, want.Payload) {
			t.Errorf("download changed original identity or CBOR for %s", row.DID)
		}
	}
	if (seenA > 0) != visible {
		t.Errorf("downloadable private A records=%d, visible=%t", seenA, visible)
	}
	if seenB != 1 {
		t.Errorf("unaffected author's original private record count=%d, want 1", seenB)
	}
}

func assertDeactivationClientRows(t *testing.T, rows []jetstream.Event, a, b segment.Event, visible bool) {
	t.Helper()
	seenA, seenB := 0, 0
	for _, row := range rows {
		if row.Commit == nil {
			continue
		}
		var want segment.Event
		switch row.DID {
		case a.DID:
			seenA++
			want = a
		case b.DID:
			seenB++
			want = b
		default:
			t.Errorf("standard client introduced unrelated author %q", row.DID)
			continue
		}
		if row.Space != want.Space || row.Commit.Collection != want.Collection || row.Commit.Rev != want.Rev || row.Commit.CID != fixtureCID(t, want.Payload, cid.DagCBOR).String() || !bytes.Equal(row.Commit.RecordCBOR, want.Payload) {
			t.Errorf("standard client changed original namespace, revision, CID or CBOR for %s", row.DID)
		}
		if row.DID == a.DID && row.Commit.Rkey != a.Rkey {
			t.Error("standard client changed the reactivated author's original record path")
		}
		if row.Commit.Rkey == want.Rkey && row.Seq != want.Seq {
			t.Errorf("standard client changed original sequence for %s: got %d, want %d", row.DID, row.Seq, want.Seq)
		}
	}
	if (seenA > 0) != visible {
		t.Errorf("standard client received private A records=%d, visible=%t", seenA, visible)
	}
	if seenB == 0 {
		t.Error("standard client lost the unaffected author's private CBOR")
	}
}

func deactivationLiveThrough(t *testing.T, ctx context.Context, runtime *archive.Runtime, after, through uint64) []jetstream.Event {
	t.Helper()
	client, err := jetstream.Subscribe("http://"+runtime.Addr(), jetstream.WithSpaces(), jetstream.WithLiveCursor(after), jetstream.WithBatchSize(1), jetstream.WithHTTPClient(DefaultHTTPClient(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	var rows []jetstream.Event
	for batch, err := range client.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, batch.Events()...)
		if batch.LastCursor() == through {
			return rows
		}
	}
	t.Fatal("standard live replay ended before unaffected author's barrier")
	return nil
}
