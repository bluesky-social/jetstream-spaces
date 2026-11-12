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
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
)

func dagCBORCID(t *testing.T, data []byte) cid.Cid {
	t.Helper()
	prefix := cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 32}
	value, err := prefix.Sum(data)
	if err != nil {
		t.Fatal(err)
	}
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
		if err != nil {
			t.Error(err)
		}
		if string(body) != string(data) {
			t.Errorf("uploaded bytes did not match")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"blob": map[string]any{
			"$type": "blob", "ref": map[string]string{"$link": blobCID.String()},
			"mimeType": gpxMIME, "size": len(data),
		}})
	}))
	t.Cleanup(server.Close)
	api := &atclient.APIClient{Host: server.URL, Client: server.Client()}
	blob, err := (&App{}).uploadRouteBlob(context.Background(), api, data, gpxMIME)
	if err != nil {
		t.Fatal(err)
	}
	if blob.Ref.Link != blobCID.String() || blob.Size != int64(len(data)) || blob.MIMEType != gpxMIME {
		t.Fatalf("unexpected blob: %+v", blob)
	}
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
	if err != nil {
		t.Fatal(err)
	}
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
		if input.Space != projSpace || input.Repo != owner || input.Collection != projCollection {
			t.Errorf("unexpected input: %+v", input)
		}
		var record map[string]any
		if err := json.Unmarshal(input.Record, &record); err != nil {
			t.Error(err)
			return
		}
		if record["title"] != "Ridge loop" || record["sport"] != "hike" || record["routeFormat"] != "gpx" {
			t.Errorf("unexpected record: %+v", record)
		}
		if record["distanceMeters"] != float64(222) || record["elevationGainMeters"] != float64(11) {
			t.Errorf("stats were not rounded to integers: %+v", record)
		}
		route, ok := record["route"].(map[string]any)
		if !ok || route["$type"] != "blob" || route["mimeType"] != gpxMIME {
			t.Errorf("unexpected route: %+v", record["route"])
		}
		uri := syntax.NewSpaceURI(syntax.SpaceRef(projSpace), syntax.DID(owner), syntax.NSID(projCollection), syntax.RecordKey(rkey))
		_ = json.NewEncoder(w).Encode(map[string]string{"uri": uri.String(), "cid": recordCID.String()})
	}))
	t.Cleanup(server.Close)
	api := &atclient.APIClient{Host: server.URL, Client: server.Client()}
	if err := (&App{cfg: Config{ActivityCollection: projCollection}}).createActivity(context.Background(),
		&Viewer{DID: owner}, api, space, "Ridge loop", "hike", "", summary, blob); err != nil {
		t.Fatal(err)
	}
}

func TestRouteBounds(t *testing.T) {
	t.Parallel()

	points := []latLng{{Lat: 10, Lng: -5}, {Lat: -2, Lng: 8}, {Lat: 4, Lng: 1}}
	bounds := routeBounds(points)
	if bounds[0] != (latLng{Lat: -2, Lng: -5}) || bounds[1] != (latLng{Lat: 10, Lng: 8}) {
		t.Fatalf("bounds = %+v", bounds)
	}
	if empty := routeBounds(nil); empty != [2]latLng{} {
		t.Fatalf("empty bounds = %+v", empty)
	}
}
