package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atclient"
)

const (
	webOwnerDID  = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	webReaderDID = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
	webSpaceRef  = "at://" + webOwnerDID + "/space/com.example.trailfeed/self"
)

func webTestApp(t *testing.T) *App {
	t.Helper()
	store, err := openStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := initWebStore(context.Background(), store); err != nil {
		t.Fatal(err)
	}
	if err := initProjection(context.Background(), store, "http://127.0.0.1:3002"); err != nil {
		t.Fatal(err)
	}
	return &App{store: store, cfg: Config{SpaceType: "com.example.trailfeed", ActivityCollection: "com.example.trailactivity", CheerCollection: "com.example.trailcheer"}}
}

func webNativeClient(t *testing.T, handler http.HandlerFunc) *atclient.APIClient {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return &atclient.APIClient{Host: server.URL, Client: server.Client()}
}

func TestWebMembershipIsCurrentAndPaginated(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	var allowed atomic.Bool
	allowed.Store(true)
	var requests atomic.Int32
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/xrpc/com.atproto.memberspace.listMembers" || r.URL.Query().Get("space") != webSpaceRef || r.URL.Query().Get("limit") != "1000" {
			t.Errorf("unexpected member request: %s", r.URL.Path)
			http.Error(w, "bad request", 400)
			return
		}
		if r.URL.Query().Get("cursor") == "" {
			_, _ = w.Write([]byte(`{"cursor":"next","members":[{"did":"` + webOwnerDID + `","read":true,"write":true}]}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"members": []map[string]any{{"did": webReaderDID, "read": allowed.Load(), "write": false}}})
	})
	space := ManagedSpace{Space: webSpaceRef, Owner: webOwnerDID}
	canRead, err := app.confirmSpaceReader(context.Background(), api, space, webReaderDID)
	if err != nil || !canRead {
		t.Fatalf("reader on second page was not allowed: %v", err)
	}
	allowed.Store(false)
	canRead, err = app.confirmSpaceReader(context.Background(), api, space, webReaderDID)
	if err != nil || canRead {
		t.Fatalf("old permission survived current denial: allowed=%v err=%v", canRead, err)
	}
	if requests.Load() != 4 {
		t.Fatalf("each request must check both pages, got %d calls", requests.Load())
	}
}

func TestWebIncompleteMembershipNeverGrantsAccess(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, first, second string
		secondStatus        int
	}{
		{"later page unavailable", `{"cursor":"next","members":[{"did":"` + webReaderDID + `","read":true,"write":false}]}`, `{"error":"Unavailable"}`, 503},
		{"missing permissions", `{"members":[{"did":"` + webReaderDID + `","read":true}]}`, "", 0},
		{"missing list", `{}`, "", 0},
		{"repeated cursor", `{"cursor":"next","members":[]}`, `{"cursor":"next","members":[]}`, 200},
		{"duplicate member", `{"members":[{"did":"` + webReaderDID + `","read":true,"write":false},{"did":"` + webReaderDID + `","read":false,"write":false}]}`, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := webTestApp(t)
			api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("cursor") == "" {
					_, _ = w.Write([]byte(tc.first))
					return
				}
				w.WriteHeader(tc.secondStatus)
				_, _ = w.Write([]byte(tc.second))
			})
			allowed, err := app.confirmSpaceReader(context.Background(), api, ManagedSpace{Space: webSpaceRef, Owner: webOwnerDID}, webReaderDID)
			if err == nil || allowed {
				t.Fatalf("incomplete member response granted access: %v %v", allowed, err)
			}
		})
	}
}

func TestWebUncertainRevocationStaysDeniedUntilConfirmedAdd(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	ctx := context.Background()
	space := ManagedSpace{Space: webSpaceRef, Owner: webOwnerDID}
	var remoteCalls atomic.Int32
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) {
		remoteCalls.Add(1)
		switch r.URL.Path {
		case "/xrpc/com.atproto.memberspace.removeMember":
			denied, err := app.readerDenied(ctx, webSpaceRef, webReaderDID)
			if err != nil || !denied {
				t.Errorf("remote mutation preceded durable denial: %v", err)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"UncertainOutcome"}`))
		case "/xrpc/com.atproto.memberspace.putMember":
			var input putMemberInput
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				t.Error(err)
			}
			if input.Space != webSpaceRef || input.DID != webReaderDID || !input.Read || input.Write {
				t.Errorf("bad reader policy: %+v", input)
			}
			w.WriteHeader(http.StatusOK)
		case "/xrpc/com.atproto.memberspace.listMembers":
			_, _ = w.Write([]byte(`{"members":[{"did":"` + webOwnerDID + `","read":true,"write":true},{"did":"` + webReaderDID + `","read":true,"write":false}]}`))
		default:
			t.Errorf("unexpected RPC %s", r.URL.Path)
			http.NotFound(w, r)
		}
	})
	if err := app.changeReader(ctx, api, space, webReaderDID, false); err == nil {
		t.Fatal("uncertain removal returned success")
	}
	allowed, err := app.confirmSpaceReader(ctx, api, space, webReaderDID)
	if err != nil || allowed {
		t.Fatalf("uncertain removal leaked access: %v %v", allowed, err)
	}
	if remoteCalls.Load() != 1 {
		t.Fatal("local block must reject without consulting remote stale membership")
	}
	if err := app.changeReader(ctx, api, space, webReaderDID, true); err != nil {
		t.Fatal(err)
	}
	allowed, err = app.confirmSpaceReader(ctx, api, space, webReaderDID)
	if err != nil || !allowed {
		t.Fatalf("confirmed explicit add did not restore access: %v %v", allowed, err)
	}
}

func TestWebLocalCommitFailureCannotUnblockReader(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	ctx := context.Background()
	_, err := app.store.DB.Exec(`CREATE TRIGGER reject_unblock BEFORE DELETE ON reader_denials BEGIN SELECT RAISE(ABORT,'storage failed'); END`)
	if err != nil {
		t.Fatal(err)
	}
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, ".listMembers") {
			_, _ = w.Write([]byte(`{"members":[{"did":"` + webReaderDID + `","read":true,"write":false}]}`))
		}
	})
	err = app.changeReader(ctx, api, ManagedSpace{Space: webSpaceRef, Owner: webOwnerDID}, webReaderDID, true)
	if err == nil {
		t.Fatal("local commit failure returned success")
	}
	denied, err := app.readerDenied(ctx, webSpaceRef, webReaderDID)
	if err != nil || !denied {
		t.Fatalf("successful remote grant bypassed local failure: %v", err)
	}
}

func TestWebOwnerMembershipCannotBeDemoted(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) { t.Error("owner mutation reached the PDS") })
	space := ManagedSpace{Space: webSpaceRef, Owner: webOwnerDID}
	for _, add := range []bool{true, false} {
		if err := app.changeReader(context.Background(), api, space, webOwnerDID, add); err == nil {
			t.Fatal("owner mutation succeeded")
		}
	}
}

func TestArchivedActivitiesHideInactiveAndDeleted(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	ctx := context.Background()
	space := ManagedSpace{Space: webSpaceRef, Owner: webOwnerDID}
	if _, err := app.store.DB.Exec(`INSERT INTO author_state(did) VALUES(?)`, webOwnerDID); err != nil {
		t.Fatal(err)
	}
	_, err := app.store.DB.Exec(`INSERT INTO activities(space,did,collection,rkey,title,sport,description,started_at,duration_seconds,distance_meters,elevation_gain_meters,route_format,route_mime,route_size,route_blob_cid,route_record_cid,created_at)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		webSpaceRef, webOwnerDID, app.cfg.ActivityCollection, "own", "Own activity", "run", "", "2026-10-30T00:00:00Z", 1, 1, 1, "gpx", gpxMIME, 1, "cid", "cid", "now")
	if err != nil {
		t.Fatal(err)
	}
	activities, err := app.archivedActivities(ctx, space, &Viewer{DID: webOwnerDID})
	if err != nil || len(activities) != 1 || activities[0].Title != "Own activity" {
		t.Fatalf("activities=%+v err=%v", activities, err)
	}
	for _, state := range []struct {
		name            string
		active, deleted int
	}{
		{"inactive", 0, 0}, {"deleted", 1, 1},
	} {
		t.Run(state.name, func(t *testing.T) {
			if _, err := app.store.DB.Exec(`UPDATE author_state SET active=?,deleted=? WHERE did=?`, state.active, state.deleted, webOwnerDID); err != nil {
				t.Fatal(err)
			}
			activities, err := app.archivedActivities(ctx, space, &Viewer{DID: webOwnerDID})
			if err != nil || len(activities) != 0 {
				t.Fatalf("hidden account exposed %d activities: %v", len(activities), err)
			}
		})
	}
}

func TestShowRouteRequiresSignInAndValidAddress(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	for _, tc := range []struct {
		name, target string
		status       int
	}{
		{"no viewer", "/routes?space=x&did=y&rkey=z", http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, tc.target, nil)
			response := httptest.NewRecorder()
			app.showRoute(response, request)
			if response.Code != tc.status {
				t.Fatalf("status = %d, want %d", response.Code, tc.status)
			}
		})
	}
}

func TestMemberHandleCache(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	ctx := context.Background()
	if _, err := app.store.DB.Exec(`INSERT INTO member_handles(did,handle,updated_at) VALUES(?,?,?)`, webReaderDID, "alice.example", "now"); err != nil {
		t.Fatal(err)
	}
	handles, err := app.memberHandles(ctx)
	if err != nil || handles[webReaderDID] != "alice.example" {
		t.Fatalf("handles=%v err=%v", handles, err)
	}
}

func TestAddActivityRequiresSignIn(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	rec := httptest.NewRecorder()
	app.showAddActivity(rec, httptest.NewRequest(http.MethodGet, "/add", nil))
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/login" {
		t.Fatalf("status=%d location=%q", rec.Code, rec.Header().Get("Location"))
	}
}
