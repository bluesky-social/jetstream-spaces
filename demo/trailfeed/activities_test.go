package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/spaces"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func dagCBORCID(t *testing.T, data []byte) cid.Cid {
	t.Helper()
	prefix := cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 32}
	value, err := prefix.Sum(data)
	require.NoError(t, err)
	return value
}

func TestUploadRouteBlobVerifiesContent(t *testing.T) {
	t.Parallel()

	data := []byte("<gpx></gpx>")
	blobCID := projectionRouteCID(t, data)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.repo.uploadBlob" || r.Method != http.MethodPost {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Content-Type"); got != gpxMIME {
			t.Errorf("content type = %q", got)
		}
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Equal(t, data, body, "uploaded bytes did not match")
		_ = json.NewEncoder(w).Encode(map[string]any{"blob": map[string]any{
			"$type": "blob", "ref": map[string]string{"$link": blobCID.String()},
			"mimeType": gpxMIME, "size": len(data),
		}})
	}))
	t.Cleanup(server.Close)
	api := &atclient.APIClient{Host: server.URL, Client: server.Client()}
	blob, err := (&App{}).uploadRouteBlob(context.Background(), api, data, gpxMIME)
	require.NoError(t, err)
	require.False(t, blob.Ref.Link != blobCID.String() || blob.Size != int64(len(data)) || blob.MIMEType != gpxMIME, "unexpected blob: %+v", blob)
	// A host response that does not match the uploaded bytes is rejected.
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"blob": map[string]any{
			"$type": "blob", "ref": map[string]string{"$link": projectionRouteCID(t, []byte("other")).String()},
			"mimeType": gpxMIME, "size": len(data),
		}})
	}))
	t.Cleanup(bad.Close)
	api = &atclient.APIClient{Host: bad.URL, Client: bad.Client()}
	if _, err := (&App{}).uploadRouteBlob(context.Background(), api, data, gpxMIME); err == nil {
		t.Fatal("mismatched upload response was accepted")
	}
}

func TestCreateActivityRecordShape(t *testing.T) {
	t.Parallel()

	owner := projOwner
	space := ManagedSpace{Space: projSpace, Owner: owner}
	blobCID := projectionRouteCID(t, []byte("route bytes"))
	blob := blobRef{Type: "blob", MIMEType: gpxMIME, Size: 11}
	blob.Ref.Link = blobCID.String()
	started, err := time.Parse(time.RFC3339, "2026-10-30T08:00:00Z")
	require.NoError(t, err)
	summary := routeSummary{
		Format: "gpx", StartedAt: started, DurationSeconds: 120,
		DistanceMeters: 222.4, ElevationGainMeters: 10.6,
	}
	recordCID := dagCBORCID(t, []byte("record"))
	var rkey = "3l54abcde2222"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.space.createRecord" {
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		var input createActivityInput
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
			return
		}
		assert.False(t, input.Space != projSpace || input.Repo != owner || input.Collection != projCollection, "unexpected input: %+v", input)
		var record map[string]any
		if err := json.Unmarshal(input.Record, &record); err != nil {
			t.Error(err)
			return
		}
		assert.False(t, record["title"] != "Ridge loop" || record["sport"] != "hike" || record["routeFormat"] != "gpx", "unexpected record: %+v", record)
		assert.False(t, record["distanceMeters"] != float64(222) || record["elevationGainMeters"] != float64(11), "stats were not rounded to integers: %+v", record)
		route, ok := record["route"].(map[string]any)
		if !ok || route["$type"] != "blob" || route["mimeType"] != gpxMIME {
			t.Errorf("unexpected route: %+v", record["route"])
		}
		uri := spaces.NewSpaceURI(syntax.SpaceRef(projSpace), syntax.DID(owner), syntax.NSID(projCollection), syntax.RecordKey(rkey))
		_ = json.NewEncoder(w).Encode(map[string]string{"uri": uri.String(), "cid": recordCID.String()})
	}))
	t.Cleanup(server.Close)
	api := &atclient.APIClient{Host: server.URL, Client: server.Client()}
	require.NoError(t, (&App{cfg: Config{ActivityCollection: projCollection}}).createActivity(context.Background(),
		&Viewer{DID: owner}, api, space, "Ridge loop", "hike", "", summary, blob))
}

func TestRouteBounds(t *testing.T) {
	t.Parallel()

	points := []latLng{{Lat: 10, Lng: -5}, {Lat: -2, Lng: 8}, {Lat: 4, Lng: 1}}
	bounds := routeBounds(points)
	require.False(t, bounds[0] != (latLng{Lat: -2, Lng: -5}) || bounds[1] != (latLng{Lat: 10, Lng: 8}), "bounds = %+v", bounds)
	if empty := routeBounds(nil); empty != [2]latLng{} {
		t.Fatalf("empty bounds = %+v", empty)
	}
}
