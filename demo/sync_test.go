package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream"
	"github.com/coder/websocket"
	"github.com/jcalabro/atmos/cbor"
)

const syncTestOwner = "did:web:alice.example"
const syncTestOther = "did:web:bob.example"
const syncTestSpace = "at://did:web:alice.example/space/com.example.privatefeed/self"
const syncTestOtherSpace = "at://did:web:bob.example/space/com.example.privatefeed/self"
const syncTestCollection = "com.example.privatepost"

func syncTestApp(t *testing.T) *App {
	t.Helper()
	store, err := openStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	if err := initProjection(t.Context(), store, "http://127.0.0.1:3002"); err != nil {
		t.Fatal(err)
	}
	for _, entry := range []struct{ space, owner string }{{syncTestSpace, syncTestOwner}, {syncTestOtherSpace, syncTestOther}} {
		if _, err := store.DB.Exec("INSERT INTO spaces(space,owner,created_at) VALUES(?,?,?)", entry.space, entry.owner, "2026-10-22T00:00:00Z"); err != nil {
			t.Fatal(err)
		}
	}
	return &App{store: store, cfg: Config{PostCollection: syncTestCollection, SyncURL: "http://127.0.0.1:3002", NotificationService: "did:web:app.example#space-sync"}, brokerSecret: "test-broker"}
}

func syncTestPut(t *testing.T, seq uint64, space, did, key, text string) jetstream.Event {
	t.Helper()
	raw, err := cbor.Marshal(map[string]any{"$type": syncTestCollection, "text": text, "createdAt": "2026-10-22T00:00:00Z"})
	if err != nil {
		t.Fatal(err)
	}
	return jetstream.Event{Seq: seq, Space: space, DID: did, Kind: jetstream.KindCommit, Commit: &jetstream.Commit{Collection: syncTestCollection, Rkey: key, Operation: jetstream.OpUpdate, RecordCBOR: raw}}
}

func syncTestAccount(seq uint64, did string, active bool, status string) jetstream.Event {
	return jetstream.Event{Seq: seq, DID: did, Kind: jetstream.KindAccount, Account: &jetstream.Account{DID: did, Active: active, Status: status}}
}

func syncTestApply(t *testing.T, app *App, events ...jetstream.Event) {
	t.Helper()
	for _, event := range events {
		if err := app.applyProjectionEvent(t.Context(), event); err != nil {
			t.Fatal(err)
		}
	}
}

func syncTestCount(t *testing.T, app *App, query string, args ...any) int {
	t.Helper()
	var count int
	if err := app.store.DB.QueryRow(query, args...).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func syncTestVisible(t *testing.T, app *App, did string) int {
	t.Helper()
	return syncTestCount(t, app, "SELECT COUNT(*) FROM posts p JOIN author_state a ON a.did=p.did WHERE p.did=? AND a.active=1 AND a.deleted=0 AND (SELECT rebuild_at FROM checkpoint WHERE id=1)=0", did)
}

func syncTestRebuild(t *testing.T, app *App, trigger uint64, events ...jetstream.Event) {
	t.Helper()
	for _, event := range events {
		if err := app.applyRebuildEvent(t.Context(), trigger, event); err != nil {
			t.Fatal(err)
		}
	}
}

func syncTestPublish(t *testing.T, app *App, trigger, covered uint64) {
	t.Helper()
	published, err := app.publishProjectionRebuild(t.Context(), trigger, covered)
	if err != nil || !published {
		t.Fatalf("published=%v err=%v", published, err)
	}
}

func TestProjectionInvalidReplacementAndAtomicCheckpoint(t *testing.T) {
	app := syncTestApp(t)
	syncTestApply(t, app, syncTestPut(t, 1, syncTestSpace, syncTestOwner, "same", "first"), syncTestPut(t, 2, syncTestSpace, syncTestOwner, "same", "first"))
	if got := syncTestVisible(t, app, syncTestOwner); got != 1 {
		t.Fatalf("duplicate visible posts: %d", got)
	}
	invalid := syncTestPut(t, 3, syncTestSpace, syncTestOwner, "same", "invalid")
	invalid.Commit.RecordCBOR, _ = cbor.Marshal(map[string]any{"$type": "com.example.wrong", "text": "invalid"})
	syncTestApply(t, app, invalid)
	if got := syncTestVisible(t, app, syncTestOwner); got != 0 {
		t.Fatal("invalid replacement retained old private text")
	}
	if _, err := app.store.DB.Exec("CREATE TRIGGER checkpoint_failure BEFORE UPDATE ON checkpoint BEGIN SELECT RAISE(ABORT,'injected persistence failure'); END"); err != nil {
		t.Fatal(err)
	}
	if err := app.applyProjectionEvent(t.Context(), syncTestPut(t, 4, syncTestSpace, syncTestOwner, "new", "must roll back")); err == nil {
		t.Fatal("persistence failure was ignored")
	}
	if got := syncTestCount(t, app, "SELECT COUNT(*) FROM posts"); got != 0 {
		t.Fatal("record committed without its cursor")
	}
	cursor, err := app.projectionCursor(t.Context())
	if err != nil || cursor != 3 {
		t.Fatalf("checkpoint=%d, err=%v", cursor, err)
	}
}

func TestProjectionScopedLifecycleDoesNotResetOtherSpaces(t *testing.T) {
	app := syncTestApp(t)
	syncTestApply(t, app, syncTestPut(t, 1, syncTestSpace, syncTestOwner, "same", "alice"), syncTestPut(t, 2, syncTestOtherSpace, syncTestOther, "same", "bob"))
	scopedAccount := syncTestAccount(3, syncTestOther, false, "deleted")
	scopedAccount.Space = syncTestSpace
	syncTestApply(t, app, scopedAccount)
	if syncTestVisible(t, app, syncTestOther) != 1 {
		t.Fatal("scoped account envelope deleted a global author")
	}
	syncTestApply(t, app, jetstream.Event{Seq: 4, Kind: jetstream.KindSync, Space: syncTestSpace, DID: syncTestOwner, Sync: &jetstream.Sync{DID: syncTestOwner}})
	if syncTestVisible(t, app, syncTestOwner) != 0 || syncTestVisible(t, app, syncTestOther) != 1 {
		t.Fatal("scoped sync crossed the space boundary")
	}
	syncTestApply(t, app, syncTestPut(t, 5, syncTestSpace, syncTestOwner, "same", "replacement"), jetstream.Event{Seq: 6, Kind: jetstream.KindScope, Space: syncTestSpace, DID: syncTestOwner, Scope: &jetstream.Scope{Operation: "repoRemoved"}})
	if syncTestVisible(t, app, syncTestOther) != 1 {
		t.Fatal("repo withdrawal reset another space")
	}
	syncTestApply(t, app, syncTestAccount(7, syncTestOther, false, "deactivated"))
	if syncTestVisible(t, app, syncTestOther) != 0 || syncTestCount(t, app, "SELECT COUNT(*) FROM posts WHERE did=?", syncTestOther) != 1 {
		t.Fatal("inactive author was not hidden with canonical data retained")
	}
	syncTestApply(t, app, syncTestAccount(8, syncTestOther, false, "deleted"))
	if syncTestCount(t, app, "SELECT COUNT(*) FROM posts WHERE did=?", syncTestOther) != 0 {
		t.Fatal("deleted author retained contributions")
	}
	syncTestApply(t, app, jetstream.Event{Seq: 9, Kind: jetstream.KindScope, Space: syncTestSpace, Scope: &jetstream.Scope{Operation: "spaceDeleted"}})
	if syncTestCount(t, app, "SELECT COUNT(*) FROM spaces") != 1 || syncTestCount(t, app, "SELECT COUNT(*) FROM spaces WHERE space=?", syncTestOtherSpace) != 1 {
		t.Fatal("space deletion changed another catalogue entry")
	}
}

func TestProjectionRebuildCatchesWritesDeletesAndResetBeforeVisibility(t *testing.T) {
	app := syncTestApp(t)
	history := syncTestPut(t, 1, syncTestSpace, syncTestOwner, "historical", "old history")
	other := syncTestPut(t, 2, syncTestOtherSpace, syncTestOther, "other", "other history")
	inactive := syncTestAccount(3, syncTestOwner, false, "deactivated")
	active := syncTestAccount(4, syncTestOwner, true, "")
	syncTestApply(t, app, history, other, inactive, active)
	trigger, err := app.beginProjectionRebuild(t.Context())
	if err != nil || trigger != 4 {
		t.Fatalf("trigger=%d err=%v", trigger, err)
	}
	if syncTestVisible(t, app, syncTestOwner) != 0 || syncTestVisible(t, app, syncTestOther) != 0 {
		t.Fatal("reactivation did not pause every feed")
	}
	syncTestRebuild(t, app, trigger, history, other, inactive, active)
	reset := jetstream.Event{Seq: 5, Kind: jetstream.KindSync, Space: syncTestSpace, DID: syncTestOwner, Sync: &jetstream.Sync{DID: syncTestOwner}}
	write := syncTestPut(t, 6, syncTestSpace, syncTestOwner, "after-reset", "current history")
	remove := jetstream.Event{Seq: 7, Kind: jetstream.KindCommit, Space: syncTestOtherSpace, DID: syncTestOther, Commit: &jetstream.Commit{Collection: syncTestCollection, Rkey: "other", Operation: jetstream.OpDelete}}
	syncTestApply(t, app, reset, write, remove)
	if published, err := app.publishProjectionRebuild(t.Context(), trigger, 4); err != nil || published {
		t.Fatalf("published behind canonical cursor: %v %v", published, err)
	}
	if syncTestVisible(t, app, syncTestOwner) != 0 || syncTestVisible(t, app, syncTestOther) != 0 {
		t.Fatal("incomplete replay released feed visibility")
	}
	syncTestRebuild(t, app, trigger, reset, write, remove)
	syncTestPublish(t, app, trigger, 7)
	if syncTestVisible(t, app, syncTestOwner) != 1 || syncTestVisible(t, app, syncTestOther) != 0 {
		t.Fatal("rebuild lost a live write or restored a deleted post")
	}
	if syncTestCount(t, app, "SELECT COUNT(*) FROM posts WHERE rkey='historical'") != 0 || syncTestCount(t, app, "SELECT COUNT(*) FROM posts WHERE rkey='after-reset'") != 1 {
		t.Fatal("rebuild ignored the ordered scoped reset")
	}
}

func TestProjectionNewActivationRestartsFullReplay(t *testing.T) {
	app := syncTestApp(t)
	owner := syncTestPut(t, 1, syncTestSpace, syncTestOwner, "owner-history", "owner")
	other := syncTestPut(t, 2, syncTestOtherSpace, syncTestOther, "other-history", "other")
	ownerInactive := syncTestAccount(3, syncTestOwner, false, "deactivated")
	otherInactive := syncTestAccount(4, syncTestOther, false, "deactivated")
	ownerActive := syncTestAccount(5, syncTestOwner, true, "")
	syncTestApply(t, app, ownerInactive, otherInactive, ownerActive)
	trigger, err := app.beginProjectionRebuild(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// The first replay omits Bob's history while the source still hides Bob.
	syncTestRebuild(t, app, trigger, owner)
	otherActive := syncTestAccount(6, syncTestOther, true, "")
	syncTestApply(t, app, otherActive)
	if published, err := app.publishProjectionRebuild(t.Context(), trigger, 6); published || !errors.Is(err, errProjectionRebuildChanged) {
		t.Fatalf("new activation did not fence old replay: %v %v", published, err)
	}
	trigger, err = app.beginProjectionRebuild(t.Context())
	if err != nil || trigger != 6 || syncTestCount(t, app, "SELECT COUNT(*) FROM rebuild_posts") != 0 {
		t.Fatalf("full replay was not reset: trigger=%d err=%v", trigger, err)
	}
	syncTestRebuild(t, app, trigger, owner, other, ownerInactive, otherInactive, ownerActive, otherActive)
	syncTestPublish(t, app, trigger, 6)
	if syncTestVisible(t, app, syncTestOwner) != 1 || syncTestVisible(t, app, syncTestOther) != 1 {
		t.Fatal("restarted replay did not restore both complete histories")
	}
}

func TestProjectionNewerLifecycleRemainsHiddenAtPublication(t *testing.T) {
	for _, status := range []string{"deactivated", "deleted"} {
		t.Run(status, func(t *testing.T) {
			app := syncTestApp(t)
			history := syncTestPut(t, 1, syncTestSpace, syncTestOwner, "retained", "canonical")
			other := syncTestPut(t, 2, syncTestOtherSpace, syncTestOther, "other", "other")
			inactive := syncTestAccount(3, syncTestOwner, false, "suspended")
			active := syncTestAccount(4, syncTestOwner, true, "")
			syncTestApply(t, app, history, other, inactive, active)
			trigger, err := app.beginProjectionRebuild(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			syncTestRebuild(t, app, trigger, history, other, inactive, active)
			latest := syncTestAccount(5, syncTestOwner, false, status)
			syncTestApply(t, app, latest)
			if published, err := app.publishProjectionRebuild(t.Context(), trigger, 4); err != nil || published {
				t.Fatalf("published before latest lifecycle: %v %v", published, err)
			}
			syncTestRebuild(t, app, trigger, latest)
			syncTestPublish(t, app, trigger, 5)
			if syncTestVisible(t, app, syncTestOwner) != 0 || syncTestVisible(t, app, syncTestOther) != 1 {
				t.Fatal("publication exposed a newer inactive author or hid the other feed")
			}
			want := 1
			if status == "deleted" {
				want = 0
			}
			if syncTestCount(t, app, "SELECT COUNT(*) FROM posts WHERE did=?", syncTestOwner) != want {
				t.Fatal("publication did not preserve current deletion state")
			}
		})
	}
}

func TestProjectionInterruptedRebuildStaysPausedAfterRestart(t *testing.T) {
	dir := t.TempDir()
	store, err := openStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := initProjection(t.Context(), store, "archive-a"); err != nil {
		t.Fatal(err)
	}
	app := &App{store: store, cfg: Config{PostCollection: syncTestCollection}}
	for _, entry := range []struct{ space, owner string }{{syncTestSpace, syncTestOwner}, {syncTestOtherSpace, syncTestOther}} {
		if _, err := store.DB.Exec("INSERT INTO spaces(space,owner,created_at) VALUES(?,?,?)", entry.space, entry.owner, "2026-10-22T00:00:00Z"); err != nil {
			t.Fatal(err)
		}
	}
	other := syncTestPut(t, 1, syncTestOtherSpace, syncTestOther, "other", "other")
	inactive := syncTestAccount(10, syncTestOwner, false, "deactivated")
	active := syncTestAccount(11, syncTestOwner, true, "")
	syncTestApply(t, app, other, inactive, active)
	trigger, err := app.beginProjectionRebuild(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	history := syncTestPut(t, 2, syncTestSpace, syncTestOwner, "before-install", "old private history")
	syncTestRebuild(t, app, trigger, history)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = openStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	app.store = store
	if err := initProjection(t.Context(), store, "archive-b"); err == nil {
		t.Fatal("checkpoint accepted a different archive")
	}
	if err := initProjection(t.Context(), store, "archive-a"); err != nil {
		t.Fatal(err)
	}
	if rebuilding, err := app.projectionRebuilding(t.Context()); err != nil || !rebuilding {
		t.Fatalf("restart lost durable rebuild fence: %v %v", rebuilding, err)
	}
	if syncTestVisible(t, app, syncTestOwner) != 0 || syncTestVisible(t, app, syncTestOther) != 0 || syncTestCount(t, app, "SELECT COUNT(*) FROM rebuild_posts") != 0 {
		t.Fatal("restart exposed posts or trusted interrupted replacement rows")
	}
	trigger, err = app.beginProjectionRebuild(t.Context())
	if err != nil || trigger != 11 {
		t.Fatalf("trigger=%d err=%v", trigger, err)
	}
	syncTestRebuild(t, app, trigger, other, history, inactive, active)
	syncTestPublish(t, app, trigger, 11)
	if syncTestVisible(t, app, syncTestOwner) != 1 || syncTestVisible(t, app, syncTestOther) != 1 {
		t.Fatal("restart did not restore every feed from complete history")
	}
}

func TestProjectionMigrationPreservesConsentCursorAndOldFence(t *testing.T) {
	app := syncTestApp(t)
	if err := initAuthStore(t.Context(), app.store); err != nil {
		t.Fatal(err)
	}
	if err := initWebStore(t.Context(), app.store); err != nil {
		t.Fatal(err)
	}
	data := authTestData(t)
	data.AccountDID = syntax.DID(syncTestOwner)
	grant, cookie, csrf := authTestConsent(t, app.store, data)
	syncTestApply(t, app, syncTestPut(t, 1, syncTestOtherSpace, syncTestOther, "retained", "retained"))
	if _, err := app.store.DB.Exec("INSERT INTO reader_denials(space,did) VALUES(?,?)", syncTestSpace, syncTestOther); err != nil {
		t.Fatal(err)
	}
	if _, err := app.store.DB.Exec(`
		DROP TABLE author_state;
		CREATE TABLE author_state(did TEXT PRIMARY KEY,active INTEGER NOT NULL DEFAULT 1,deleted INTEGER NOT NULL DEFAULT 0,lifecycle_seq INTEGER NOT NULL DEFAULT 0,recovering INTEGER NOT NULL DEFAULT 0);
		DROP TABLE checkpoint;
		CREATE TABLE checkpoint(id INTEGER PRIMARY KEY CHECK(id=1),source TEXT NOT NULL,cursor INTEGER NOT NULL DEFAULT 0);
		INSERT INTO checkpoint(id,source,cursor) VALUES(1,'http://127.0.0.1:3002',9);
		CREATE TABLE projection_recovery(did TEXT PRIMARY KEY,generation INTEGER NOT NULL,cutoff INTEGER NOT NULL);
		CREATE TABLE projection_journal(seq INTEGER PRIMARY KEY,event BLOB NOT NULL);
		CREATE TABLE projection_budget(id INTEGER PRIMARY KEY,events INTEGER NOT NULL,bytes INTEGER NOT NULL);
		CREATE TABLE projection_shadow(space TEXT,did TEXT,collection TEXT,rkey TEXT,text TEXT,created_at TEXT);
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := app.store.DB.Exec("INSERT INTO author_state(did,active,lifecycle_seq,recovering) VALUES(?,1,8,1),(?,1,0,0)", syncTestOwner, syncTestOther); err != nil {
		t.Fatal(err)
	}
	if err := initProjection(t.Context(), app.store, "wrong-archive"); err == nil {
		t.Fatal("migration accepted a different source")
	}
	if syncTestCount(t, app, "SELECT recovering FROM author_state WHERE did=?", syncTestOwner) != 1 {
		t.Fatal("failed migration removed the old visibility fence")
	}
	if err := initProjection(t.Context(), app.store, app.cfg.SyncURL); err != nil {
		t.Fatal(err)
	}
	if rebuilding, err := app.projectionRebuilding(t.Context()); err != nil || !rebuilding {
		t.Fatalf("migration lifted an old recovery fence: %v %v", rebuilding, err)
	}
	cursor, err := app.projectionCursor(t.Context())
	if err != nil || cursor != 9 {
		t.Fatalf("migration lost source cursor: %d %v", cursor, err)
	}
	current, err := app.store.CurrentGrant(t.Context(), syncTestOwner)
	if err != nil || current.GrantID != grant.GrantID || current.Version != grant.Version {
		t.Fatal("migration replaced or lost consent")
	}
	if syncTestCount(t, app, "SELECT COUNT(*) FROM oauth_browsers WHERE token_hash=? AND session_id=? AND csrf=?", authTokenHash(cookie), data.SessionID, csrf) != 1 ||
		syncTestCount(t, app, "SELECT COUNT(*) FROM reader_denials WHERE space=? AND did=?", syncTestSpace, syncTestOther) != 1 ||
		syncTestCount(t, app, "SELECT COUNT(*) FROM spaces") != 2 || syncTestCount(t, app, "SELECT COUNT(*) FROM posts WHERE rkey='retained'") != 1 {
		t.Fatal("migration changed sessions, membership denials, catalogue or retained posts")
	}
	if syncTestVisible(t, app, syncTestOther) != 0 {
		t.Fatal("migration exposed an unrelated feed before the full rebuild")
	}
	if syncTestCount(t, app, "SELECT COUNT(*) FROM pragma_table_info('author_state') WHERE name IN ('recovering','lifecycle_seq')") != 0 ||
		syncTestCount(t, app, "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('projection_recovery','projection_journal','projection_budget','projection_shadow')") != 0 {
		t.Fatal("migration retained obsolete projection state")
	}
}

func TestProjectionFailedPublicationKeepsAllFeedsPaused(t *testing.T) {
	app := syncTestApp(t)
	history := syncTestPut(t, 1, syncTestSpace, syncTestOwner, "history", "history")
	other := syncTestPut(t, 2, syncTestOtherSpace, syncTestOther, "other", "other")
	inactive := syncTestAccount(3, syncTestOwner, false, "deactivated")
	active := syncTestAccount(4, syncTestOwner, true, "")
	syncTestApply(t, app, history, other, inactive, active)
	trigger, err := app.beginProjectionRebuild(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	syncTestRebuild(t, app, trigger, history, other, inactive, active)
	if _, err := app.store.DB.Exec("CREATE TRIGGER publication_failure BEFORE UPDATE OF rebuild_at ON checkpoint WHEN NEW.rebuild_at=0 BEGIN SELECT RAISE(ABORT,'injected publication failure'); END"); err != nil {
		t.Fatal(err)
	}
	if published, err := app.publishProjectionRebuild(t.Context(), trigger, 4); err == nil || published {
		t.Fatalf("publication failure was ignored: %v %v", published, err)
	}
	if syncTestVisible(t, app, syncTestOwner) != 0 || syncTestVisible(t, app, syncTestOther) != 0 || syncTestCount(t, app, "SELECT COUNT(*) FROM posts") != 2 {
		t.Fatal("failed swap exposed feeds or lost retained rows")
	}
	if _, err := app.store.DB.Exec("DROP TRIGGER publication_failure"); err != nil {
		t.Fatal(err)
	}
	syncTestPublish(t, app, trigger, 4)
}

func TestProjectionOnlyRelevantFirstActivationStartsRebuild(t *testing.T) {
	app := syncTestApp(t)
	syncTestApply(t, app, syncTestAccount(1, "did:web:unrelated.example", true, ""))
	if rebuilding, err := app.projectionRebuilding(t.Context()); err != nil || rebuilding {
		t.Fatalf("unrelated author paused feeds: %v %v", rebuilding, err)
	}
	syncTestApply(t, app, syncTestAccount(2, syncTestOwner, true, ""))
	if rebuilding, err := app.projectionRebuilding(t.Context()); err != nil || !rebuilding {
		t.Fatalf("first managed activation did not fence history: %v %v", rebuilding, err)
	}
}

func TestProjectionReplayAheadPreservesLifecycleAndCatalogue(t *testing.T) {
	app := syncTestApp(t)
	syncTestApply(t, app, syncTestAccount(1, syncTestOwner, true, ""))
	trigger, err := app.beginProjectionRebuild(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	identity := jetstream.Event{Seq: 2, Kind: jetstream.KindIdentity, DID: syncTestOwner, Identity: &jetstream.Identity{DID: syncTestOwner, Handle: "alice.example"}}
	deleted := jetstream.Event{Seq: 3, Kind: jetstream.KindScope, Space: syncTestSpace, Scope: &jetstream.Scope{Operation: "spaceDeleted"}}
	syncTestRebuild(t, app, trigger, identity, deleted)
	if syncTestCount(t, app, "SELECT COUNT(*) FROM spaces WHERE space=?", syncTestSpace) != 0 || syncTestCount(t, app, "SELECT COUNT(*) FROM sync_deleted_spaces WHERE space=?", syncTestSpace) != 1 {
		t.Fatal("replay advanced past a catalogue deletion without applying it")
	}
	newActivation := syncTestAccount(4, syncTestOther, true, "")
	if err := app.applyRebuildEvent(t.Context(), trigger, newActivation); !errors.Is(err, errProjectionRebuildChanged) {
		t.Fatalf("replay overtook a new activation without restarting: %v", err)
	}
	cursor, err := app.projectionCursor(t.Context())
	if err != nil || cursor != 4 || syncTestCount(t, app, "SELECT active FROM author_state WHERE did=?", syncTestOther) != 1 || syncTestCount(t, app, "SELECT rebuild_at FROM checkpoint WHERE id=1") != 4 {
		t.Fatalf("replay lost canonical lifecycle/cursor: %d %v", cursor, err)
	}
}

func TestSyncProviderAuthenticatesBeforeReadingBody(t *testing.T) {
	app := syncTestApp(t)
	r := httptest.NewRequest(http.MethodPost, "/xrpc/network.bsky.spacesync.getAuthorization", &syncUnreadableBody{t: t})
	w := httptest.NewRecorder()
	app.syncAuthorization(w, r)
	if w.Code != 401 {
		t.Fatalf("got %d", w.Code)
	}
}

type syncUnreadableBody struct{ t *testing.T }

func (body *syncUnreadableBody) Read([]byte) (int, error) {
	body.t.Fatal("unauthenticated provider read the body")
	return 0, io.EOF
}

func TestSyncCatalogueRevisionAndStrictPagination(t *testing.T) {
	app := syncTestApp(t)
	request := func(target string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, target, nil)
		w := httptest.NewRecorder()
		app.syncCatalogue(w, r)
		return w
	}
	first := request("/xrpc/network.bsky.spacesync.listManagedSpaces?limit=1")
	var page struct {
		Spaces   []string `json:"spaces"`
		Cursor   string   `json:"cursor"`
		Revision string   `json:"revision"`
	}
	if err := json.Unmarshal(first.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if first.Code != 200 || len(page.Spaces) != 1 || page.Cursor == "" {
		t.Fatal("catalogue did not paginate")
	}
	second := request("/xrpc/network.bsky.spacesync.listManagedSpaces?cursor=" + url.QueryEscape(page.Cursor) + "&limit=1")
	var next struct {
		Spaces   []string `json:"spaces"`
		Revision string   `json:"revision"`
	}
	if err := json.Unmarshal(second.Body.Bytes(), &next); err != nil {
		t.Fatal(err)
	}
	if second.Code != 200 || len(next.Spaces) != 1 || next.Spaces[0] <= page.Spaces[0] || next.Revision != page.Revision {
		t.Fatal("catalogue pages did not preserve strict revision ordering")
	}
	if _, err := app.store.DB.Exec("DELETE FROM spaces WHERE space=?", syncTestOtherSpace); err != nil {
		t.Fatal(err)
	}
	if got := request("/xrpc/network.bsky.spacesync.listManagedSpaces?cursor=" + url.QueryEscape(page.Cursor)).Code; got != 400 {
		t.Fatal("stale cursor was accepted")
	}
	for _, query := range []string{"limit=0", "limit=1001", "limit=1&limit=2", "limit=%zz", "limit=1;cursor=x"} {
		if got := request("/xrpc/network.bsky.spacesync.listManagedSpaces?" + query).Code; got != 400 {
			t.Fatalf("accepted malformed catalogue query %q", query)
		}
	}
}

func TestSyncRelayVerifiesAndForwardsOriginalNotification(t *testing.T) {
	app := syncTestApp(t)
	key, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	public, err := key.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	directory := identity.NewMockDirectory()
	directory.Insert(identity.Identity{DID: syntax.DID(syncTestOwner), Keys: map[string]identity.VerificationMethod{"atproto": {Type: "Multikey", PublicKeyMultibase: public.Multibase()}}})
	app.dir = directory
	method := syntax.NSID("com.atproto.space.notifyWrite")
	token, err := auth.SignServiceAuth(syntax.DID(syncTestOwner), app.cfg.NotificationService, time.Minute, &method, key)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(" {\n \"repo\":\"" + syncTestOwner + "\",\"space\":\"" + syncTestSpace + "\",\"repoRev\":\"3l54abcde2222\",\"hash\":{\"$bytes\":\"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\"}}\n")
	var calls atomic.Int32
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		got, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(got, body) {
			t.Error("relay changed original Lexicon bytes")
		}
		if r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("relay replaced the original authority signature")
		}
		w.WriteHeader(204)
	}))
	defer daemon.Close()
	app.cfg.SyncURL = daemon.URL
	app.client = &http.Client{Timeout: time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	serve := func(authorization string) int {
		r := httptest.NewRequest(http.MethodPost, "/xrpc/"+method.String(), bytes.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", authorization)
		w := httptest.NewRecorder()
		app.syncNotification(w, r)
		return w.Code
	}
	if got := serve("Bearer " + token); got != 204 {
		t.Fatalf("verified relay returned %d", got)
	}
	wrongAudience, err := auth.SignServiceAuth(syntax.DID(syncTestOwner), "did:web:other.example#space-sync", time.Minute, &method, key)
	if err != nil {
		t.Fatal(err)
	}
	if got := serve("Bearer " + wrongAudience); got != 401 {
		t.Fatalf("wrong-audience signature returned %d", got)
	}
	parts := strings.Split(token, ".")
	parts[2] = strings.Repeat("A", len(parts[2]))
	if got := serve("Bearer " + strings.Join(parts, ".")); got != 401 {
		t.Fatalf("forged signature returned %d", got)
	}
	if calls.Load() != 1 {
		t.Fatal("unverified notification reached the private daemon")
	}
	// An upstream failure is never acknowledged as successful delivery.
	daemon.Close()
	if got := serve("Bearer " + token); got != 503 {
		t.Fatalf("failed forwarding returned %d", got)
	}
}

func TestProjectionNormalizesTimestampOrder(t *testing.T) {
	app := syncTestApp(t)
	for i, entry := range []struct{ key, created string }{
		{"fraction", "2026-10-22T00:00:00.1Z"},
		{"exact", "2026-10-22T02:00:00+02:00"},
		{"later", "2026-10-21T23:00:01-01:00"},
	} {
		event := syncTestPut(t, uint64(i+1), syncTestSpace, syncTestOwner, entry.key, "timestamp")
		var err error
		event.Commit.RecordCBOR, err = cbor.Marshal(map[string]any{"$type": syncTestCollection, "text": "timestamp", "createdAt": entry.created})
		if err != nil {
			t.Fatal(err)
		}
		syncTestApply(t, app, event)
	}
	rows, err := app.store.DB.Query("SELECT rkey,created_at FROM posts ORDER BY created_at")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	want := []string{"exact", "fraction", "later"}
	index := 0
	for rows.Next() {
		var key, created string
		if err := rows.Scan(&key, &created); err != nil {
			t.Fatal(err)
		}
		if index >= len(want) || key != want[index] || len(created) != len("2006-01-02T15:04:05.000000000Z") {
			t.Fatalf("incorrect normalized order: %s %s", key, created)
		}
		index++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if index != len(want) {
		t.Fatal("missing timestamp rows")
	}
}

func TestProjectionMalformedProtocolDoesNotAdvanceCursor(t *testing.T) {
	app := syncTestApp(t)
	event := syncTestPut(t, 1, syncTestSpace, syncTestOwner, "x", "valid")
	event.Commit.Operation = jetstream.Operation("unknown")
	if err := app.applyProjectionEvent(t.Context(), event); err == nil {
		t.Fatal("invalid stream operation was accepted")
	}
	cursor, err := app.projectionCursor(t.Context())
	if err != nil || cursor != 0 {
		t.Fatalf("invalid event advanced cursor to %d: %v", cursor, err)
	}
	if projectionTemporary(io.ErrUnexpectedEOF) {
		t.Fatal("malformed record EOF would be retried forever")
	}
}

func TestProjectionRetriesLiveTailReconnectErrors(t *testing.T) {
	for _, err := range []error{
		fmt.Errorf("jetstream: live tail reconnecting: read: %w", io.ErrUnexpectedEOF),
		fmt.Errorf("jetstream: live tail reconnecting: %w", websocket.CloseError{Code: websocket.StatusAbnormalClosure}),
		fmt.Errorf("jetstream: live tail reconnecting: %w", errors.New("dial: connection reset")),
	} {
		if !projectionTemporary(err) {
			t.Fatalf("recoverable live-tail reconnect was treated as fatal: %v", err)
		}
	}
	if projectionTemporary(io.ErrUnexpectedEOF) {
		t.Fatal("bare decoder EOF must remain fatal")
	}
	if !projectionTemporary(websocket.CloseError{Code: websocket.StatusAbnormalClosure}) {
		t.Fatal("abnormal websocket closure must be retried")
	}
}

func TestSyncProviderFreshDelegationsAndLocalExclusions(t *testing.T) {
	app := syncTestApp(t)
	if err := initAuthStore(t.Context(), app.store); err != nil {
		t.Fatal(err)
	}
	data := authTestData(t)
	data.AccountDID = syntax.DID(syncTestOwner)
	grant, _, _ := authTestConsent(t, app.store, data)
	app.oauth = authTestApp(t, app.store).oauth
	app.cfg.PDSURL = "https://pds.example"
	var calls atomic.Int32
	app.oauth.Client.Transport = authTestTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/xrpc/com.atproto.space.getDelegationToken" || r.URL.Query().Get("space") != syncTestSpace || r.Header.Get("DPoP") == "" {
			t.Error("delegation did not use the authenticated scoped PDS API")
		}
		call := calls.Add(1)
		if call == 1 {
			return authTestResponse(`{"token":"first-fresh-delegation"}`), nil
		}
		return authTestResponse(`{"token":"next-fresh-delegation"}`), nil
	})
	request := func(excluded []string) *httptest.ResponseRecorder {
		body, err := json.Marshal(map[string]any{"space": syncTestSpace, "excludeGrantIds": excluded})
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, "/xrpc/network.bsky.spacesync.getAuthorization", bytes.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+app.brokerSecret)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		app.syncAuthorization(w, r)
		return w
	}
	first := request(nil)
	if first.Code != 200 || !strings.Contains(first.Body.String(), "first-fresh-delegation") {
		t.Fatalf("fresh delegation failed: %d", first.Code)
	}
	if got := request([]string{grant.GrantID}).Code; got != 400 || calls.Load() != 1 {
		t.Fatal("excluded grant was used upstream")
	}
	second := request(nil)
	if second.Code != 200 || !strings.Contains(second.Body.String(), "next-fresh-delegation") || calls.Load() != 2 {
		t.Fatal("acquisition exclusion was permanent or delegation was cached")
	}
	app.oauth.Client.Transport = authTestTransport(func(r *http.Request) (*http.Response, error) {
		app.policyMu.Lock()
		_, err := app.store.DB.ExecContext(r.Context(), "DELETE FROM oauth_grants WHERE did=?", syncTestOwner)
		app.policyMu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		return authTestResponse(`{"token":"late-after-logout"}`), nil
	})
	late := request(nil)
	if late.Code != 400 || strings.Contains(late.Body.String(), "late-after-logout") {
		t.Fatal("provider released stale delegation after logout")
	}
}

func TestSyncProviderChecksActualWholeSpaceScope(t *testing.T) {
	app := syncTestApp(t)
	if err := initAuthStore(t.Context(), app.store); err != nil {
		t.Fatal(err)
	}
	data := authTestData(t)
	data.AccountDID = syntax.DID(syncTestOwner)
	data.Scopes = []string{"atproto", "space:com.example.privatefeed?authority=*&skey=self&action=read_self"}
	authTestConsent(t, app.store, data)
	app.oauth = authTestApp(t, app.store).oauth
	app.cfg.PDSURL = "https://pds.example"
	app.oauth.Client.Transport = authTestTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("insufficient granted scope reached PDS")
		return nil, io.EOF
	})
	body, err := json.Marshal(map[string]string{"space": syncTestSpace})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, "/xrpc/network.bsky.spacesync.getAuthorization", bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+app.brokerSecret)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	app.syncAuthorization(w, r)
	if w.Code != 400 || !strings.Contains(w.Body.String(), "InsufficientScope") {
		t.Fatalf("read_self counted as whole-space permission: %d", w.Code)
	}
}

func TestProjectionOwnerOnlyAndLifecycleKeepsConsent(t *testing.T) {
	app := syncTestApp(t)
	if err := initAuthStore(t.Context(), app.store); err != nil {
		t.Fatal(err)
	}
	data := authTestData(t)
	data.AccountDID = syntax.DID(syncTestOwner)
	grant, _, _ := authTestConsent(t, app.store, data)
	syncTestApply(t, app, syncTestPut(t, 1, syncTestSpace, syncTestOther, "reader-write", "not an owner"))
	if syncTestCount(t, app, "SELECT COUNT(*) FROM posts") != 0 {
		t.Fatal("projection accepted a reader-authored post")
	}
	syncTestApply(t, app, syncTestPut(t, 2, syncTestSpace, syncTestOwner, "owner-write", "owner"), syncTestAccount(3, syncTestOwner, false, "deleted"))
	current, err := app.store.CurrentGrant(t.Context(), syncTestOwner)
	if err != nil || current.GrantID != grant.GrantID || current.Version != grant.Version {
		t.Fatal("author lifecycle deleted or replaced saved consent")
	}
	if syncTestCount(t, app, "SELECT COUNT(*) FROM posts") != 0 {
		t.Fatal("account deletion did not purge owner posts")
	}
}
