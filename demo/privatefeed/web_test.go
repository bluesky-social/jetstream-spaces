package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atclient"
)

const webOwnerDID = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
const webReaderDID = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
const webSpaceRef = "at://" + webOwnerDID + "/space/com.example.privatefeed/self"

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
	return &App{store: store, cfg: Config{SpaceType: "com.example.privatefeed", PostCollection: "com.example.privatepost"}}
}

func webNativeClient(t *testing.T, handler http.HandlerFunc) *atclient.APIClient {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return &atclient.APIClient{Host: server.URL, Client: server.Client()}
}

func TestWebMembershipIsCurrentAndPaginated(t *testing.T) {
	app := webTestApp(t)
	var allowed atomic.Bool
	allowed.Store(true)
	var requests atomic.Int32
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/xrpc/com.atproto.simplespace.listMembers" || r.URL.Query().Get("space") != webSpaceRef || r.URL.Query().Get("limit") != "1000" {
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
	app := webTestApp(t)
	ctx := context.Background()
	space := ManagedSpace{Space: webSpaceRef, Owner: webOwnerDID}
	var remoteCalls atomic.Int32
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) {
		remoteCalls.Add(1)
		switch r.URL.Path {
		case "/xrpc/com.atproto.simplespace.removeMember":
			// The local deny must be durable before even sending the mutation.
			denied, err := app.readerDenied(ctx, webSpaceRef, webReaderDID)
			if err != nil || !denied {
				t.Errorf("remote mutation preceded durable denial: %v", err)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"UncertainOutcome"}`))
		case "/xrpc/com.atproto.simplespace.putMember":
			var input putMemberInput
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				t.Error(err)
			}
			if input.Space != webSpaceRef || input.DID != webReaderDID || !input.Read || input.Write {
				t.Errorf("bad reader policy: %+v", input)
			}
			w.WriteHeader(http.StatusOK)
		case "/xrpc/com.atproto.simplespace.listMembers":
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
		t.Fatalf("confirmed explicit add did not restore access: %v", err)
	}
}

func TestWebLocalCommitFailureCannotUnblockReader(t *testing.T) {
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
	app := webTestApp(t)
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) { t.Error("owner mutation reached the PDS") })
	space := ManagedSpace{Space: webSpaceRef, Owner: webOwnerDID}
	for _, add := range []bool{true, false} {
		if err := app.changeReader(context.Background(), api, space, webOwnerDID, add); err == nil {
			t.Fatal("owner mutation succeeded")
		}
	}
}

func TestWebArchiveHidesInactiveDeletedAndOtherWriters(t *testing.T) {
	app := webTestApp(t)
	ctx := context.Background()
	space := ManagedSpace{Space: webSpaceRef, Owner: webOwnerDID}
	if _, err := app.store.DB.Exec(`INSERT INTO author_state(did) VALUES(?),(?)`, webOwnerDID, webReaderDID); err != nil {
		t.Fatal(err)
	}
	_, err := app.store.DB.Exec(`INSERT INTO posts(space,did,collection,rkey,text,created_at) VALUES(?,?,?,?,?,?),(?,?,?,?,?,?),(?,?,?,?,?,?)`,
		webSpaceRef, webOwnerDID, app.cfg.PostCollection, "own", "owner post", "2026-10-22T00:00:00Z",
		webSpaceRef, webReaderDID, app.cfg.PostCollection, "other", "unauthorized writer", "2026-10-22T00:00:00Z",
		webSpaceRef, webOwnerDID, "com.example.other", "collection", "wrong collection", "2026-10-22T00:00:00Z")
	if err != nil {
		t.Fatal(err)
	}
	posts, err := app.archivedPosts(ctx, space)
	if err != nil || len(posts) != 1 || posts[0].Text != "owner post" {
		t.Fatalf("incorrect projected posts: %+v %v", posts, err)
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
			posts, err := app.archivedPosts(ctx, space)
			if err != nil || len(posts) != 0 {
				t.Fatalf("hidden author leaked posts: %+v %v", posts, err)
			}
		})
	}
}

func TestWebRebuildPauseHidesAllAuthorsWithoutDeletingPosts(t *testing.T) {
	app := webTestApp(t)
	ctx := t.Context()
	spaces := []ManagedSpace{
		{Space: webSpaceRef, Owner: webOwnerDID},
		{Space: "at://" + webReaderDID + "/space/" + app.cfg.SpaceType + "/self", Owner: webReaderDID},
	}
	for _, space := range spaces {
		if _, err := app.store.DB.Exec(`INSERT INTO author_state(did) VALUES(?)`, space.Owner); err != nil {
			t.Fatal(err)
		}
		if _, err := app.store.DB.Exec(`INSERT INTO posts(space,did,collection,rkey,text,created_at) VALUES(?,?,?,?,?,?)`, space.Space, space.Owner, app.cfg.PostCollection, "post", space.Owner, "2026-10-22T00:00:00Z"); err != nil {
			t.Fatal(err)
		}
	}
	for _, marker := range []int{0, 17, 0} {
		if _, err := app.store.DB.Exec(`UPDATE checkpoint SET rebuild_at=? WHERE id=1`, marker); err != nil {
			t.Fatal(err)
		}
		for _, space := range spaces {
			posts, err := app.archivedPosts(ctx, space)
			if err != nil {
				t.Fatal(err)
			}
			if marker != 0 {
				if len(posts) != 0 {
					t.Fatalf("rebuilding feed exposed %s's posts", space.Owner)
				}
			} else if len(posts) != 1 || posts[0].Text != space.Owner {
				t.Fatalf("ready feed lost %s's post: %+v", space.Owner, posts)
			}
		}
	}
}

func TestWebPostTextUnicodeBoundary(t *testing.T) {
	if !validPostText(strings.Repeat("🌻", 280)) {
		t.Fatal("280 Unicode characters must fit")
	}
	if validPostText(strings.Repeat("🌻", 281)) || validPostText(" \n\t ") || validPostText(string([]byte{0xff})) {
		t.Fatal("invalid post text was accepted")
	}
}

func TestWebTemplateEscapesPostsAndNames(t *testing.T) {
	app := webTestApp(t)
	w := httptest.NewRecorder()
	app.renderWeb(w, webPage{Title: "Private posts", Viewer: &Viewer{DID: webReaderDID, CSRF: "token"}, Posts: []postView{{Post: Post{DID: webOwnerDID, Text: `<script>alert("private")</script>`}, Handle: `<img src=x onerror=alert(1)>`}}})
	if w.Code != http.StatusOK {
		t.Fatalf("template failed with %d", w.Code)
	}
	body := w.Body.String()
	if strings.Contains(body, "<script>") || strings.Contains(body, "<img src=x") || !strings.Contains(body, "&lt;script&gt;") {
		t.Fatal("unescaped post content in HTML")
	}
	if w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("private HTML must not be cached")
	}
}

func testHandler(t *testing.T, app *App) http.Handler {
	t.Helper()
	handler, err := app.Handler()
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

func TestWebFormResponsesPreserveOriginWithoutReferrerQueries(t *testing.T) {
	base := webTestApp(t)
	if err := initAuthStore(t.Context(), base.store); err != nil {
		t.Fatal(err)
	}
	app := authTestApp(t, base.store)
	_, cookie, _ := authTestConsent(t, app.store, authTestData(t))
	server := httptest.NewServer(testHandler(t, app))
	defer server.Close()
	for _, path := range []string{"/", "/allowlist"} {
		r, err := http.NewRequest(http.MethodGet, server.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		r.AddCookie(&http.Cookie{Name: sessionCookieName, Value: cookie})
		response, err := server.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		if err := response.Body.Close(); err != nil {
			t.Error(err)
		}
		if response.StatusCode != http.StatusOK {
			t.Fatalf("form page %s returned %d", path, response.StatusCode)
		}
		// Both policies retain Origin on HTTPS form posts and omit referrer
		// paths and query strings. no-referrer instead makes form Origin null.
		switch policy := response.Header.Get("Referrer-Policy"); policy {
		case "origin", "strict-origin":
		default:
			t.Fatalf("form page %s needs an origin-preserving, query-hiding referrer policy, got %q", path, policy)
		}
	}
}

func TestWebNativeRPCDoesNotRetryUncertainMutation(t *testing.T) {
	var calls atomic.Int32
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		connection, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		if err := connection.Close(); err != nil {
			t.Error(err)
		}
	})
	err := nativeRPC(context.Background(), api, "com.atproto.simplespace.removeMember", nil, removeMemberInput{Space: webSpaceRef, DID: webReaderDID}, nil)
	if err == nil || calls.Load() != 1 {
		t.Fatalf("uncertain mutation was retried: calls=%d err=%v", calls.Load(), err)
	}
	var apiErr *atclient.APIError
	if errors.As(err, &apiErr) {
		t.Fatal("connection failure was misreported as a definitive API response")
	}
}

func TestWebMutationsRequireBrowserSignIn(t *testing.T) {
	app := webTestApp(t)
	mux := http.NewServeMux()
	app.registerWeb(mux)
	for _, path := range []string{"/space", "/posts", "/allowlist/add", "/allowlist/remove"} {
		t.Run(path, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, path, strings.NewReader("csrf=not-a-session&text=post&reader="+webReaderDID))
			request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, request)
			if w.Code != http.StatusUnauthorized {
				t.Fatalf("anonymous mutation returned %d", w.Code)
			}
			if w.Header().Get("Cache-Control") != "no-store" {
				t.Fatal("mutation response can be cached")
			}
		})
	}
}

func TestWebDoesNotAdoptAnExistingPublicSpace(t *testing.T) {
	app := webTestApp(t)
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/xrpc/com.atproto.simplespace.createSpace":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"SpaceAlreadyExists"}`))
		case "/xrpc/com.atproto.simplespace.getSpace":
			_ = json.NewEncoder(w).Encode(nativeSpace{URI: webSpaceRef, ReadPolicy: spacePolicy{Type: "com.atproto.simplespace.defs#publicPolicy"}, WritePolicy: spacePolicy{Type: memberListPolicy}, AppAccess: spacePolicy{Type: openAppPolicy}})
		default:
			t.Errorf("unsafe existing space reached another RPC: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	})
	if err := app.createOwnSpace(context.Background(), api, &Viewer{DID: webOwnerDID}); err == nil {
		t.Fatal("public space was adopted")
	}
	if _, err := app.ownSpace(context.Background(), webOwnerDID); !isMissingSpace(err) {
		t.Fatalf("unsafe space entered catalogue: %v", err)
	}
}

func TestWebDeletedSpaceCannotReenterCatalogue(t *testing.T) {
	app := webTestApp(t)
	if _, err := app.store.DB.Exec(`INSERT INTO sync_deleted_spaces(space) VALUES(?)`, webSpaceRef); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "this address cannot be reused", http.StatusConflict)
	})
	if err := app.createOwnSpace(t.Context(), api, &Viewer{DID: webOwnerDID}); err == nil {
		t.Fatal("deleted space was recreated")
	}
	if calls.Load() != 0 {
		t.Fatal("deleted space recreation reached the PDS")
	}
	if _, err := app.ownSpace(t.Context(), webOwnerDID); !isMissingSpace(err) {
		t.Fatalf("deleted space reentered the catalogue: %v", err)
	}
}
