package archive

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream-spaces/internal/testhttp"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/gt"
	"github.com/stretchr/testify/require"
)

func TestDeactivationProjectionDeletionAndConditionalDownloads(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	a, b, c := testRecord("space:private", "did:plc:a", 1), testRecord("space:private", "did:plc:b", 2), testRecord("space:private", "did:plc:c", 3)
	u := &runtimeUpstream{bootstrap: func(ctx context.Context, s *Sink) error {
		_, err := s.Apply(ctx, testRows(a, b, c), nil)
		return err
	}}
	r, sink, stop := launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: u, MaxEventsPerBlock: 4})
	files, err := ingest.SegmentFiles(filepath.Join(dir, "segments"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	name := filepath.Base(files[0].Path)
	originals := map[string]segment.Event{a.DID: a, b.DID: b, c.DID: c}
	get := func(headers http.Header) ([]byte, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+r.Addr()+"/xrpc/network.bsky.jetstream.spaces.getSegment?name="+url.QueryEscape(name), nil)
		require.NoError(t, err)
		req.Header = headers
		response, err := testhttp.Client(t).Do(req)
		require.NoError(t, err)
		defer func() { _ = response.Body.Close() }()
		require.Equal(t, http.StatusOK, response.StatusCode, "stale full-view validators must not select a 304 or an old Range generation")
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		return body, response.Header.Get("ETag")
	}
	assertRows := func(path string, expected map[string]bool) {
		t.Helper()
		reader, err := segment.Open(segment.ReaderConfig{Path: path})
		require.NoError(t, err)
		defer func() { _ = reader.Close() }()
		seen := make(map[string]bool)
		for i := range reader.Blocks() {
			rows, err := reader.DecodeBlock(i)
			require.NoError(t, err)
			for _, row := range rows {
				if row.Space == "" {
					continue
				}
				require.True(t, expected[row.DID], "private bytes for unavailable author %s in %s", row.DID, path)
				if row.Kind.IsMaterialization() {
					require.True(t, bytes.Equal(row.Payload, originals[row.DID].Payload), "unrelated canonical CBOR changed")
					seen[row.DID] = true
				}
			}
		}
		for did := range expected {
			require.True(t, seen[did], "available author %s was lost", did)
		}
	}
	assertBody := func(body []byte, expected map[string]bool) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "download.jss")
		require.NoError(t, os.WriteFile(path, body, 0600))
		assertRows(path, expected)
	}
	account := func(did string, active bool, status string) {
		t.Helper()
		value := &comatproto.SyncSubscribeRepos_Account{DID: did, Active: active}
		if status != "" {
			value.Status = gt.Some(status)
		}
		payload, err := value.MarshalCBOR()
		require.NoError(t, err)
		_, err = sink.Apply(ctx, testRows(segment.Event{Kind: segment.KindAccount, DID: did, WitnessedAt: time.Now().UnixMicro(), Payload: payload}), nil)
		require.NoError(t, err)
	}

	baseline, fullETag := get(nil)
	assertBody(baseline, map[string]bool{a.DID: true, b.DID: true, c.DID: true})
	account(a.DID, false, "deactivated")
	projected, projectedETag := get(http.Header{"If-None-Match": {fullETag}})
	require.NotEqual(t, fullETag, projectedETag)
	assertBody(projected, map[string]bool{b.DID: true, c.DID: true})
	ranged, _ := get(http.Header{"Range": {"bytes=0-63"}, "If-Range": {fullETag}})
	assertBody(ranged, map[string]bool{b.DID: true, c.DID: true})

	// Simulate abandoned full payload copies from interrupted projection work.
	// A deletion must remove these too, not just the currently indexed view.
	views := filepath.Join(dir, "serving-views")
	for _, file := range []string{"abandoned.jss", ".projection-abandoned.jss.tmp"} {
		require.NoError(t, os.WriteFile(filepath.Join(views, file), projected, 0600))
	}
	account(b.DID, false, "deleted")
	for _, file := range []string{"abandoned.jss", ".projection-abandoned.jss.tmp"} {
		_, err := os.Stat(filepath.Join(views, file))
		require.True(t, os.IsNotExist(err), "confirmed deletion retained abandoned projected payload %s", file)
	}
	entries, err := os.ReadDir(views)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	for _, entry := range entries {
		assertRows(filepath.Join(views, entry.Name()), map[string]bool{c.DID: true})
	}
	for _, row := range ledgerRows(t, dir) {
		require.False(t, row.Space != "" && row.DID == b.DID, "canonical deletion retained B's private bytes")
	}
	deleted, _ := get(http.Header{"If-None-Match": {projectedETag}})
	assertBody(deleted, map[string]bool{c.DID: true})

	stop()
	r, sink, stop = launchRuntime(t, Config{DataDir: dir, Addr: "127.0.0.1:0", Upstream: &runtimeUpstream{}, MaxEventsPerBlock: 4})
	restarted, _ := get(nil)
	assertBody(restarted, map[string]bool{c.DID: true})
	account(a.DID, true, "")
	reactivated, _ := get(nil)
	assertBody(reactivated, map[string]bool{a.DID: true, c.DID: true})
	_, err = os.Stat(views)
	require.True(t, os.IsNotExist(err), "no-inactive fast path retained disposable view payloads")
	stop()
}
