package xrpcapi

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/endpoint"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/stretchr/testify/require"
)

func TestSpacesArchiveUsesNamespaceContract(t *testing.T) {
	t.Parallel()
	base, _ := newTestServer(t, 1)
	server := New(Config{Src: base.src, Endpoints: endpoint.Spaces})
	srv := httptest.NewServer(server.Handler())
	defer srv.Close()
	for _, path := range []string{
		"/xrpc/network.bsky.jetstream.spaces.listSegments?limit=1",
		"/xrpc/network.bsky.jetstream.spaces.getSegment?name=seg_0000000000.jss",
		"/xrpc/network.bsky.jetstream.spaces.getBlock?segment=seg_0000000000.jss&blockIndex=0",
	} {
		for _, version := range []string{"&protocolVersion=1", "&protocolVersion=2", "&protocolVersion=3", "&spaces=ignored", "&limit=1&limit=2"} {
			resp := doGet(t, srv.URL+path+version)
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			require.NoError(t, err)
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, path+version)
			require.Equal(t, "application/json", resp.Header.Get("Content-Type"))
			var envelope struct {
				Error string `json:"error"`
			}
			require.NoError(t, json.Unmarshal(body, &envelope))
			require.Equal(t, "InvalidRequest", envelope.Error)
		}
		resp := doGet(t, srv.URL+path)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Empty(t, resp.Header.Get("Jetstream-Protocol-Version"))
		_ = resp.Body.Close()
	}
}

func TestPlanSnapshotStrictObjectAndMetadataValidation(t *testing.T) {
	t.Parallel()
	base, _ := newTestServer(t, 0)
	srv := httptest.NewServer(New(Config{Src: base.src, Endpoints: endpoint.Spaces}).Handler())
	defer srv.Close()
	for _, body := range []string{
		`{"protocolVersion":1}`, `{"protocolVersion":2}`, `{"protocolVersion":3}`, `{"protocolVersion":null}`,
		`{"spaces":["a"]}`, `{"space":"a"}`,
		`{"$type":"wrong.input"}`, `{"dids":null}`,
		`{"afterSeq":0,"afterSeq":0}`, `{} {}`, `null`, `[]`,
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+endpoint.Spaces.Path(endpoint.PlanSnapshot), strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := srv.Client().Do(req)
		require.NoError(t, err)
		data, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		require.NoError(t, err)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode, body)
		var envelope struct {
			Error string `json:"error"`
		}
		require.NoError(t, json.Unmarshal(data, &envelope))
		require.Equal(t, "InvalidRequest", envelope.Error)
	}
	for _, typ := range []string{"", "network.bsky.jetstream.planSnapshot", "network.bsky.jetstream.planSnapshot#input"} {
		input := map[string]any{}
		if typ != "" {
			input["$type"] = typ
		}
		resp := doPostJSON(t, srv.URL+endpoint.Spaces.Path(endpoint.PlanSnapshot), input)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Empty(t, resp.Header.Get("Jetstream-Protocol-Version"))
		_ = resp.Body.Close()
	}
}

func TestScopedArchiveRequiresSpacesNamespace(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	name := ingest.SegmentFilename(0)
	writer, err := segment.New(segment.Config{Path: filepath.Join(dir, name), FormatVersion: segment.FormatVersion2})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	_, err = writer.Append(segment.Event{
		Seq: 1, WitnessedAt: 1_730_000_000_000_000, Kind: segment.KindCreate,
		Space: "at://did:plc:authority/com.atproto.space.space/a", DID: "did:plc:author",
		Collection: "app.bsky.feed.post", Rkey: "r", Rev: "r", Payload: []byte{0xa0},
	})
	require.NoError(t, err)
	_, err = writer.Seal()
	require.NoError(t, err)
	src, err := manifest.Open(manifest.Options{SegmentsDir: dir, Logger: slog.Default()})
	require.NoError(t, err)
	require.NoError(t, src.Wait(t.Context()))
	for _, family := range []endpoint.Family{endpoint.Public, endpoint.Spaces} {
		t.Run(family.NSID(endpoint.ListSegments), func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(New(Config{Src: src, Endpoints: family}).Handler())
			t.Cleanup(srv.Close)
			status := http.StatusBadRequest
			if family == endpoint.Spaces {
				status = http.StatusOK
			}
			for _, path := range []string{
				family.Path(endpoint.ListSegments),
				family.Path(endpoint.GetSegment) + "?name=" + name,
				family.Path(endpoint.GetBlock) + "?segment=" + name + "&blockIndex=0",
			} {
				resp := doGet(t, srv.URL+path)
				require.Equal(t, status, resp.StatusCode, path)
				require.Empty(t, resp.Header.Get("Jetstream-Protocol-Version"))
				require.NoError(t, resp.Body.Close())
			}
			resp := doPostJSON(t, srv.URL+family.Path(endpoint.PlanSnapshot), map[string]any{})
			require.Equal(t, status, resp.StatusCode)
			require.Empty(t, resp.Header.Get("Jetstream-Protocol-Version"))
			require.NoError(t, resp.Body.Close())
		})
	}
}
