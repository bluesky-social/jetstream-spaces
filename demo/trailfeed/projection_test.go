package main

import (
	"context"
	"database/sql"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atdata"
	jetstream "github.com/bluesky-social/space-sync/jetstream"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
)

const (
	projOwner      = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	projOther      = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
	projSpace      = "at://" + projOwner + "/space/com.example.trailfeed/self"
	projOtherSpace = "at://" + projOther + "/space/com.example.trailfeed/self"
	projCollection = "com.example.trailactivity"
	projCheer      = "com.example.trailcheer"
	projSpaceType  = "com.example.trailfeed"
)

func projectionTestApp(t *testing.T) *App {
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
	for _, entry := range []struct{ space, owner string }{{projSpace, projOwner}, {projOtherSpace, projOther}} {
		if _, err := store.DB.Exec(`INSERT INTO spaces(space,owner,handle,created_at) VALUES(?,?,?,?)`,
			entry.space, entry.owner, "", "2026-10-30T00:00:00Z"); err != nil {
			t.Fatal(err)
		}
	}
	return &App{store: store, cfg: Config{SpaceType: projSpaceType, ActivityCollection: projCollection, CheerCollection: projCheer}}
}

func projectionRouteCID(t *testing.T, data []byte) cid.Cid {
	t.Helper()
	prefix := cid.Prefix{Version: 1, Codec: cid.Raw, MhType: multihash.SHA2_256, MhLength: 32}
	value, err := prefix.Sum(data)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func projectionRecord(t *testing.T, routeCID cid.Cid, routeSize int64, mutate func(map[string]any)) ([]byte, string) {
	t.Helper()
	value := map[string]any{
		"$type":               projCollection,
		"title":               "Ridge loop",
		"sport":               "hike",
		"description":         "A test activity",
		"startedAt":           "2026-10-30T08:00:00Z",
		"durationSeconds":     int64(120),
		"distanceMeters":      int64(222),
		"elevationGainMeters": int64(10),
		"route": atdata.Blob{
			Ref: atdata.CIDLink(routeCID), MimeType: gpxMIME, Size: routeSize,
		},
		"routeFormat": "gpx",
	}
	if mutate != nil {
		mutate(value)
	}
	raw, err := atdata.MarshalCBOR(value)
	if err != nil {
		t.Fatal(err)
	}
	prefix := cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 32}
	recordCID, err := prefix.Sum(raw)
	if err != nil {
		t.Fatal(err)
	}
	return raw, recordCID.String()
}

func projectionCommitEvent(seq uint64, space, did, rkey string, raw []byte, recordCID string) jetstream.Event {
	return jetstream.Event{
		Seq: seq, Kind: jetstream.KindCommit, Space: space, DID: did,
		Commit: &jetstream.Commit{Operation: jetstream.OpCreate, Collection: projCollection, Rkey: rkey, CID: recordCID, RecordCBOR: raw},
	}
}

func projectionDeleteEvent(seq uint64, space, did, rkey string) jetstream.Event {
	return jetstream.Event{
		Seq: seq, Kind: jetstream.KindCommit, Space: space, DID: did,
		Commit: &jetstream.Commit{Operation: jetstream.OpDelete, Collection: projCollection, Rkey: rkey},
	}
}

func TestProjectionStoresOwnerActivity(t *testing.T) {
	t.Parallel()

	app := projectionTestApp(t)
	ctx := context.Background()
	routeCID := projectionRouteCID(t, []byte("route bytes"))
	raw, recordCID := projectionRecord(t, routeCID, 11, nil)
	if err := app.applyProjectionEvent(ctx, projectionCommitEvent(1, projSpace, projOwner, "3abc", raw, recordCID)); err != nil {
		t.Fatal(err)
	}
	activity, err := app.localActivity(ctx, projSpace, projOwner, "3abc")
	if err != nil {
		t.Fatal(err)
	}
	if activity.Title != "Ridge loop" || activity.Sport != "hike" || activity.DurationSeconds != 120 ||
		activity.DistanceMeters != 222 || activity.RouteBlobCID != routeCID.String() ||
		activity.RouteMIMEType != gpxMIME || activity.RouteSize != 11 {
		t.Fatalf("unexpected activity: %+v", activity)
	}
	if cursor, err := app.projectionCursor(ctx); err != nil || cursor != 1 {
		t.Fatalf("cursor=%d err=%v", cursor, err)
	}
}

func TestProjectionRejectsInvalidRecords(t *testing.T) {
	t.Parallel()

	app := projectionTestApp(t)
	ctx := context.Background()
	routeCID := projectionRouteCID(t, []byte("route bytes"))
	tests := map[string]func(map[string]any){
		"wrong type":  func(value map[string]any) { value["$type"] = "com.example.other" },
		"empty title": func(value map[string]any) { value["title"] = " " },
		"bad sport":   func(value map[string]any) { value["sport"] = "fly" },
		"bad format":  func(value map[string]any) { value["routeFormat"] = "kml" },
		"bad mime": func(value map[string]any) {
			value["route"] = atdata.Blob{Ref: atdata.CIDLink(routeCID), MimeType: "text/plain", Size: 11}
		},
		"zero route": func(value map[string]any) {
			value["route"] = atdata.Blob{Ref: atdata.CIDLink(routeCID), MimeType: gpxMIME, Size: 0}
		},
		"negative time":   func(value map[string]any) { value["durationSeconds"] = int64(-1) },
		"bad start":       func(value map[string]any) { value["startedAt"] = "yesterday" },
		"infinite length": func(value map[string]any) { value["distanceMeters"] = 1e20 },
	}
	seq := uint64(1)
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			raw, recordCID := projectionRecord(t, routeCID, 11, mutate)
			if err := app.applyProjectionEvent(ctx, projectionCommitEvent(seq, projSpace, projOwner, "bad", raw, recordCID)); err != nil {
				t.Fatal(err)
			}
			if _, err := app.localActivity(ctx, projSpace, projOwner, "bad"); err != sql.ErrNoRows {
				t.Fatalf("invalid activity was stored: %v", err)
			}
			seq++
		})
	}
	// A valid-looking record with a mismatched CID must also be ignored.
	raw, _ := projectionRecord(t, routeCID, 11, nil)
	wrongCID := projectionRouteCID(t, []byte("different"))
	if err := app.applyProjectionEvent(ctx, projectionCommitEvent(seq, projSpace, projOwner, "cid", raw, wrongCID.String())); err != nil {
		t.Fatal(err)
	}
	if _, err := app.localActivity(ctx, projSpace, projOwner, "cid"); err != sql.ErrNoRows {
		t.Fatal("record with a mismatched CID was stored")
	}
}

func TestProjectionIgnoresOtherWritersAndCollections(t *testing.T) {
	t.Parallel()

	app := projectionTestApp(t)
	ctx := context.Background()
	routeCID := projectionRouteCID(t, []byte("route bytes"))
	raw, recordCID := projectionRecord(t, routeCID, 11, nil)
	if err := app.applyProjectionEvent(ctx, projectionCommitEvent(1, projSpace, projOther, "other-writer", raw, recordCID)); err != nil {
		t.Fatal(err)
	}
	if _, err := app.localActivity(ctx, projSpace, projOther, "other-writer"); err != sql.ErrNoRows {
		t.Fatal("another writer's activity was stored")
	}
	event := projectionCommitEvent(2, projSpace, projOwner, "collection", raw, recordCID)
	event.Commit.Collection = "com.example.other"
	if err := app.applyProjectionEvent(ctx, event); err != nil {
		t.Fatal(err)
	}
	if _, err := app.localActivity(ctx, projSpace, projOwner, "collection"); err != sql.ErrNoRows {
		t.Fatal("wrong collection was stored")
	}
}

func TestProjectionDeletesAndLifecycle(t *testing.T) {
	t.Parallel()

	app := projectionTestApp(t)
	ctx := context.Background()
	routeCID := projectionRouteCID(t, []byte("route bytes"))
	raw, recordCID := projectionRecord(t, routeCID, 11, nil)
	if err := app.applyProjectionEvent(ctx, projectionCommitEvent(1, projSpace, projOwner, "3abc", raw, recordCID)); err != nil {
		t.Fatal(err)
	}
	viewer := &Viewer{DID: projOwner}
	activities, err := app.archivedActivities(ctx, ManagedSpace{Space: projSpace, Owner: projOwner}, viewer)
	if err != nil || len(activities) != 1 {
		t.Fatalf("activities=%d err=%v", len(activities), err)
	}
	if err := app.applyProjectionEvent(ctx, projectionDeleteEvent(2, projSpace, projOwner, "3abc")); err != nil {
		t.Fatal(err)
	}
	activities, err = app.archivedActivities(ctx, ManagedSpace{Space: projSpace, Owner: projOwner}, viewer)
	if err != nil || len(activities) != 0 {
		t.Fatalf("delete left %d activities: %v", len(activities), err)
	}
	if err := app.applyProjectionEvent(ctx, projectionCommitEvent(3, projSpace, projOwner, "3def", raw, recordCID)); err != nil {
		t.Fatal(err)
	}
	deactivated := jetstream.Event{Seq: 4, Kind: jetstream.KindAccount, DID: projOwner,
		Account: &jetstream.Account{DID: projOwner, Active: false, Status: "deactivated"}}
	if err := app.applyProjectionEvent(ctx, deactivated); err != nil {
		t.Fatal(err)
	}
	activities, err = app.archivedActivities(ctx, ManagedSpace{Space: projSpace, Owner: projOwner}, viewer)
	if err != nil || len(activities) != 0 {
		t.Fatalf("inactive account exposed %d activities: %v", len(activities), err)
	}
	deleted := jetstream.Event{Seq: 5, Kind: jetstream.KindAccount, DID: projOwner,
		Account: &jetstream.Account{DID: projOwner, Active: false, Status: "deleted"}}
	if err := app.applyProjectionEvent(ctx, deleted); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := app.store.DB.QueryRow(`SELECT COUNT(*) FROM activities WHERE did=?`, projOwner).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("deleted account retained %d rows", count)
	}
}

func TestArchivedActivitiesRejectsOtherWritersAndCollections(t *testing.T) {
	t.Parallel()

	app := projectionTestApp(t)
	ctx := context.Background()
	space := ManagedSpace{Space: projSpace, Owner: projOwner}
	if _, err := app.store.DB.Exec(`INSERT INTO author_state(did) VALUES(?)`, projOwner); err != nil {
		t.Fatal(err)
	}
	_, err := app.store.DB.Exec(`INSERT INTO activities(space,did,collection,rkey,title,sport,description,started_at,duration_seconds,distance_meters,elevation_gain_meters,route_format,route_mime,route_size,route_blob_cid,route_record_cid,created_at)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?),(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		projSpace, projOwner, projCollection, "own", "Own", "run", "", "2026-10-30T00:00:00Z", 1, 1, 1, "gpx", gpxMIME, 1, "cid", "cid", "now",
		projSpace, projOther, projCollection, "other", "Other", "run", "", "2026-10-30T00:00:00Z", 1, 1, 1, "gpx", gpxMIME, 1, "cid", "cid", "now")
	if err != nil {
		t.Fatal(err)
	}
	activities, err := app.archivedActivities(ctx, space, &Viewer{DID: projOwner})
	if err != nil || len(activities) != 1 || activities[0].Title != "Own" {
		t.Fatalf("activities=%+v err=%v", activities, err)
	}
}

func TestVisibleActivityRequiresActiveAuthor(t *testing.T) {
	t.Parallel()

	app := projectionTestApp(t)
	ctx := context.Background()
	routeCID := projectionRouteCID(t, []byte("route bytes"))
	raw, recordCID := projectionRecord(t, routeCID, 11, nil)
	if err := app.applyProjectionEvent(ctx, projectionCommitEvent(1, projSpace, projOwner, "3abc", raw, recordCID)); err != nil {
		t.Fatal(err)
	}
	if _, err := app.visibleActivity(ctx, projSpace, projOwner, "3abc"); err != nil {
		t.Fatalf("active activity was hidden: %v", err)
	}
	if _, err := app.store.DB.Exec(`UPDATE author_state SET deleted=1 WHERE did=?`, projOwner); err != nil {
		t.Fatal(err)
	}
	if _, err := app.visibleActivity(ctx, projSpace, projOwner, "3abc"); err != sql.ErrNoRows {
		t.Fatalf("deleted author activity was visible: %v", err)
	}
}

func TestRouteCacheRoundTrip(t *testing.T) {
	t.Parallel()

	app := projectionTestApp(t)
	ctx := context.Background()
	view := routeView{
		Format:     "gpx",
		Points:     []latLng{{Lat: 1, Lng: 2}, {Lat: 3, Lng: 4}},
		Bounds:     [2]latLng{{Lat: 1, Lng: 2}, {Lat: 3, Lng: 4}},
		PointCount: 2,
	}
	if err := app.saveCachedRoute(ctx, "bafkroute", view); err != nil {
		t.Fatal(err)
	}
	got, found, err := app.cachedRoute(ctx, "bafkroute", "gpx")
	if err != nil || !found {
		t.Fatalf("cache lookup: %v %v", found, err)
	}
	if got.Format != view.Format || len(got.Points) != 2 || got.Bounds != view.Bounds || got.PointCount != 2 {
		t.Fatalf("cached route differs: %+v", got)
	}
	if _, found, err := app.cachedRoute(ctx, "bafkroute", "fit"); err != nil || found {
		t.Fatalf("format mismatch returned a route: %v %v", found, err)
	}
}

func TestProjectionRebuildPublishesOnlyVisibleOwners(t *testing.T) {
	t.Parallel()

	app := projectionTestApp(t)
	ctx := context.Background()
	routeCID := projectionRouteCID(t, []byte("route bytes"))
	raw, recordCID := projectionRecord(t, routeCID, 11, nil)
	if err := app.applyProjectionEvent(ctx, projectionCommitEvent(1, projSpace, projOwner, "3abc", raw, recordCID)); err != nil {
		t.Fatal(err)
	}
	if _, err := app.store.DB.Exec(`UPDATE checkpoint SET rebuild_at=1 WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	trigger, err := app.beginProjectionRebuild(ctx)
	if err != nil || trigger != 1 {
		t.Fatalf("trigger=%d err=%v", trigger, err)
	}
	// Rebuilds replay into the side table; the live table stays paused until
	// complete coverage is published.
	if _, err := app.store.DB.Exec(`INSERT INTO rebuild_activities(space,did,collection,rkey,title,sport,description,started_at,duration_seconds,distance_meters,elevation_gain_meters,route_format,route_mime,route_size,route_blob_cid,route_record_cid,created_at)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		projSpace, projOwner, projCollection, "rebuilt", "Rebuilt", "run", "", "2026-10-30T00:00:00Z", 1, 1, 1, "gpx", gpxMIME, 1, routeCID.String(), recordCID, "now"); err != nil {
		t.Fatal(err)
	}
	if _, err := app.store.DB.Exec(`UPDATE author_state SET deleted=1 WHERE did=?`, projOther); err != nil {
		t.Fatal(err)
	}
	published, err := app.publishProjectionRebuild(ctx, trigger, 1)
	if err != nil || !published {
		t.Fatalf("published=%v err=%v", published, err)
	}
	activities, err := app.archivedActivities(ctx, ManagedSpace{Space: projSpace, Owner: projOwner}, &Viewer{DID: projOwner})
	if err != nil || len(activities) != 1 || activities[0].Title != "Rebuilt" {
		t.Fatalf("rebuilt activities=%+v err=%v", activities, err)
	}
	if rebuilding, err := app.projectionRebuilding(ctx); err != nil || rebuilding {
		t.Fatalf("rebuild flag=%v err=%v", rebuilding, err)
	}
}

func projectionCheerRecord(t *testing.T, subject string, mutate func(map[string]any)) ([]byte, string) {
	t.Helper()
	value := map[string]any{
		"$type":     projCheer,
		"subject":   subject,
		"createdAt": "2026-10-30T09:00:00Z",
	}
	if mutate != nil {
		mutate(value)
	}
	raw, err := atdata.MarshalCBOR(value)
	if err != nil {
		t.Fatal(err)
	}
	prefix := cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 32}
	recordCID, err := prefix.Sum(raw)
	if err != nil {
		t.Fatal(err)
	}
	return raw, recordCID.String()
}

func projectionCheerEvent(seq uint64, space, did, rkey, subject string, raw []byte, recordCID string) jetstream.Event {
	event := projectionCommitEvent(seq, space, did, rkey, raw, recordCID)
	event.Commit.Collection = projCheer
	return event
}

func TestProjectionIndexesCheersAndRemovesThemWithActivity(t *testing.T) {
	t.Parallel()

	app := projectionTestApp(t)
	ctx := context.Background()
	routeCID := projectionRouteCID(t, []byte("route bytes"))
	activityRaw, activityCID := projectionRecord(t, routeCID, 11, nil)
	subject := projSpace + "/" + projOwner + "/" + projCollection + "/3abc"
	cheerRaw, cheerCID := projectionCheerRecord(t, subject, nil)
	if err := app.applyProjectionEvent(ctx, projectionCommitEvent(1, projSpace, projOwner, "3abc", activityRaw, activityCID)); err != nil {
		t.Fatal(err)
	}
	if err := app.applyProjectionEvent(ctx, projectionCheerEvent(2, projOtherSpace, projOther, "cheer", subject, cheerRaw, cheerCID)); err != nil {
		t.Fatal(err)
	}
	if _, err := app.store.DB.Exec(`INSERT INTO cheers(space,did,collection,rkey,subject_space,subject_did,subject_collection,subject_rkey,created_at)
		VALUES(?,?,?,?,?,?,?,?,?)`,
		projOtherSpace, projOther, projCheer, "cheer-2", projSpace, projOwner, projCollection, "3abc", "2026-10-30T09:01:00Z"); err != nil {
		t.Fatal(err)
	}
	activities, err := app.archivedActivities(ctx, ManagedSpace{Space: projSpace, Owner: projOwner}, &Viewer{DID: projOther})
	if err != nil || len(activities) != 1 || activities[0].CheerCount != 1 || !activities[0].Cheered {
		t.Fatalf("cheer view=%+v err=%v", activities, err)
	}
	activities, err = app.archivedActivities(ctx, ManagedSpace{Space: projSpace, Owner: projOwner}, &Viewer{DID: projOwner})
	if err != nil || len(activities) != 1 || activities[0].CheerCount != 1 || activities[0].Cheered {
		t.Fatalf("owner cheer view=%+v err=%v", activities, err)
	}
	if err := app.applyProjectionEvent(ctx, projectionDeleteEvent(3, projSpace, projOwner, "3abc")); err != nil {
		t.Fatal(err)
	}
	var cheers int
	if err := app.store.DB.QueryRow(`SELECT COUNT(*) FROM cheers`).Scan(&cheers); err != nil || cheers != 0 {
		t.Fatalf("cheers after activity delete=%d err=%v", cheers, err)
	}
}

func TestProjectionRejectsInvalidCheers(t *testing.T) {
	t.Parallel()

	app := projectionTestApp(t)
	ctx := context.Background()
	routeCID := projectionRouteCID(t, []byte("route bytes"))
	activityRaw, activityCID := projectionRecord(t, routeCID, 11, nil)
	subject := projSpace + "/" + projOwner + "/" + projCollection + "/3abc"
	if err := app.applyProjectionEvent(ctx, projectionCommitEvent(1, projSpace, projOwner, "3abc", activityRaw, activityCID)); err != nil {
		t.Fatal(err)
	}
	tests := map[string]struct {
		space, did string
		subject    string
		mutate     func(map[string]any)
	}{
		"wrong collection": {projOtherSpace, projOther, projSpace + "/" + projOwner + "/com.example.other/3abc", nil},
		"bad createdAt":    {projOtherSpace, projOther, subject, func(v map[string]any) { v["createdAt"] = "yesterday" }},
		"self cheer":       {projSpace, projOwner, subject, nil},
	}
	seq := uint64(2)
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			raw, recordCID := projectionCheerRecord(t, tc.subject, tc.mutate)
			if err := app.applyProjectionEvent(ctx, projectionCheerEvent(seq, tc.space, tc.did, "cheer", tc.subject, raw, recordCID)); err != nil {
				t.Fatal(err)
			}
			var count int
			if err := app.store.DB.QueryRow(`SELECT COUNT(*) FROM cheers`).Scan(&count); err != nil || count != 0 {
				t.Fatalf("invalid cheer stored: count=%d err=%v", count, err)
			}
			seq++
		})
	}
}

func TestProjectionRebuildPublishesCheers(t *testing.T) {
	t.Parallel()

	app := projectionTestApp(t)
	ctx := context.Background()
	for _, did := range []string{projOwner, projOther} {
		if _, err := app.store.DB.Exec(`INSERT OR IGNORE INTO author_state(did) VALUES(?)`, did); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := app.store.DB.Exec(`UPDATE checkpoint SET rebuild_at=1 WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	trigger, err := app.beginProjectionRebuild(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := app.store.DB.Exec(`INSERT INTO rebuild_activities(space,did,collection,rkey,title,sport,description,started_at,duration_seconds,distance_meters,elevation_gain_meters,route_format,route_mime,route_size,route_blob_cid,route_record_cid,created_at)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		projSpace, projOwner, projCollection, "rebuilt", "Rebuilt", "run", "", "2026-10-30T00:00:00Z", 1, 1, 1, "gpx", gpxMIME, 1, "cid", "cid", "now"); err != nil {
		t.Fatal(err)
	}
	if _, err := app.store.DB.Exec(`INSERT INTO rebuild_cheers(space,did,collection,rkey,subject_space,subject_did,subject_collection,subject_rkey,created_at)
		VALUES(?,?,?,?,?,?,?,?,?)`,
		projOtherSpace, projOther, projCheer, "cheer", projSpace, projOwner, projCollection, "rebuilt", "now"); err != nil {
		t.Fatal(err)
	}
	published, err := app.publishProjectionRebuild(ctx, trigger, 1)
	if err != nil || !published {
		t.Fatalf("published=%v err=%v", published, err)
	}
	activities, err := app.archivedActivities(ctx, ManagedSpace{Space: projSpace, Owner: projOwner}, &Viewer{DID: projOther})
	if err != nil || len(activities) != 1 || activities[0].CheerCount != 1 || !activities[0].Cheered {
		t.Fatalf("rebuilt cheer view=%+v err=%v", activities, err)
	}
}
