package xrpcapi

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bluesky-social/jetstream/internal/endpoint"
	"github.com/stretchr/testify/require"
)

func TestAggregateArchiveRequiresV2BeforeArtifactBytes(t *testing.T) {
	t.Parallel()
	base, _ := newTestServer(t, 1)
	server := New(Config{Src: base.src, Endpoints: endpoint.Spaces, RequiredProtocolVersion: 2})
	srv := httptest.NewServer(server.Handler())
	defer srv.Close()
	for _, path := range []string{
		"/xrpc/network.bsky.jetstream.spaces.listSegments?limit=1",
		"/xrpc/network.bsky.jetstream.spaces.getSegment?name=seg_0000000000.jss",
		"/xrpc/network.bsky.jetstream.spaces.getBlock?segment=seg_0000000000.jss&blockIndex=0",
	} {
		for _, version := range []string{"", "&protocolVersion=1", "&protocolVersion=3", "&protocolVersion=2&spaces=ignored", "&protocolVersion=2&protocolVersion=2"} {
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
		resp := doGet(t, srv.URL+path+"&protocolVersion=2")
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, "2", resp.Header.Get(protocolHeader))
		_ = resp.Body.Close()
	}
}

func TestPublicCapabilitiesRemainAvailable(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(New(Config{}).Handler())
	defer srv.Close()
	resp := doGet(t, srv.URL+"/xrpc/network.bsky.jetstream.getCapabilities")
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var capabilities struct {
		ProtocolVersions        []int `json:"protocolVersions"`
		FormatVersions          []int `json:"formatVersions"`
		RequiredProtocolVersion int   `json:"requiredProtocolVersion"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&capabilities))
	require.Equal(t, []int{1, 2}, capabilities.ProtocolVersions)
	require.Equal(t, []int{1, 2}, capabilities.FormatVersions)
	require.Equal(t, 1, capabilities.RequiredProtocolVersion)
	for _, method := range []endpoint.Method{
		endpoint.ListSegments, endpoint.GetSegment, endpoint.GetBlock, endpoint.GetZstdDictionary,
	} {
		spaces := doGet(t, srv.URL+endpoint.Spaces.Path(method))
		require.Contains(t, []int{http.StatusNotFound, http.StatusNotImplemented}, spaces.StatusCode)
		require.NoError(t, spaces.Body.Close())
	}
}

func TestPlanSnapshotStrictObjectAndMetadataValidation(t *testing.T) {
	t.Parallel()
	base, _ := newTestServer(t, 0)
	srv := httptest.NewServer(New(Config{Src: base.src, Endpoints: endpoint.Spaces, RequiredProtocolVersion: 2}).Handler())
	defer srv.Close()
	for _, body := range []string{
		`{}`, `{"protocolVersion":1}`, `{"protocolVersion":3}`, `{"protocolVersion":null}`,
		`{"protocolVersion":2,"spaces":["a"]}`, `{"protocolVersion":2,"space":"a"}`,
		`{"protocolVersion":2,"$type":"wrong.input"}`, `{"protocolVersion":2,"dids":null}`,
		`{"protocolVersion":2,"protocolVersion":2}`, `{"protocolVersion":2} {}`, `null`, `[]`,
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
	for _, typ := range []string{"network.bsky.jetstream.planSnapshot", "network.bsky.jetstream.planSnapshot#input"} {
		resp := doPostJSON(t, srv.URL+endpoint.Spaces.Path(endpoint.PlanSnapshot), map[string]any{"protocolVersion": 2, "$type": typ})
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, "2", resp.Header.Get(protocolHeader))
		_ = resp.Body.Close()
	}
}
