package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream"
	"github.com/coder/websocket"
	"github.com/ipfs/go-cid"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/multiformats/go-multihash"
)

const projectionUnavailableMessage = "Updates are temporarily unavailable. The app will retry automatically."

func projectionTemporary(err error) bool {
	// Live-tail reconnect churn is recoverable by contract: the SDK only
	// surfaces this prefix for dial/read failures and keeps retrying, while
	// terminal errors (bad cursor, invalid request) are returned separately.
	if strings.HasPrefix(err.Error(), "jetstream: live tail reconnecting: ") {
		return true
	}
	var responseError *xrpc.Error
	var networkError net.Error
	if errors.As(err, &responseError) || errors.As(err, &networkError) {
		return xrpc.IsTransient(err)
	}
	if errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	switch websocket.CloseStatus(err) {
	case websocket.StatusNormalClosure, websocket.StatusGoingAway, websocket.StatusNoStatusRcvd, websocket.StatusAbnormalClosure,
		websocket.StatusInternalError, websocket.StatusServiceRestart, websocket.StatusTryAgainLater, websocket.StatusBadGateway:
		return true
	}
	return false
}

func initProjection(ctx context.Context, store *Store, source string) error {
	tx, err := store.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	var hasRebuild, hasRecovering, hasLifecycle bool
	for _, column := range []struct {
		table, name string
		present     *bool
	}{{"checkpoint", "rebuild_at", &hasRebuild}, {"author_state", "recovering", &hasRecovering}, {"author_state", "lifecycle_seq", &hasLifecycle}} {
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?) WHERE name=?)", column.table, column.name).Scan(column.present); err != nil {
			return err
		}
	}
	if !hasRebuild {
		if _, err := tx.ExecContext(ctx, "ALTER TABLE checkpoint ADD COLUMN rebuild_at INTEGER NOT NULL DEFAULT 0"); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO checkpoint(id,source,cursor) VALUES(1,?,0)", source); err != nil {
		return err
	}
	var saved string
	if err := tx.QueryRowContext(ctx, "SELECT source FROM checkpoint WHERE id=1").Scan(&saved); err != nil {
		return err
	}
	if saved != source {
		return errors.New("projection checkpoint belongs to a different archive; restore the matching archive and app data")
	}
	// Preserve every old visibility fence before removing per-author recovery state.
	if hasRecovering {
		if _, err := tx.ExecContext(ctx, "UPDATE checkpoint SET rebuild_at=MAX(rebuild_at,cursor,1) WHERE EXISTS(SELECT 1 FROM author_state WHERE recovering<>0)"); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "ALTER TABLE author_state DROP COLUMN recovering"); err != nil {
			return err
		}
	}
	if hasLifecycle {
		if _, err := tx.ExecContext(ctx, "ALTER TABLE author_state DROP COLUMN lifecycle_seq"); err != nil {
			return err
		}
	}
	for _, statement := range []string{
		`CREATE TABLE IF NOT EXISTS sync_deleted_spaces(space TEXT PRIMARY KEY)`,
		`CREATE TABLE IF NOT EXISTS rebuild_activities(space TEXT NOT NULL,did TEXT NOT NULL,collection TEXT NOT NULL,rkey TEXT NOT NULL,title TEXT NOT NULL,sport TEXT NOT NULL,description TEXT NOT NULL,started_at TEXT NOT NULL,duration_seconds INTEGER NOT NULL,distance_meters REAL NOT NULL,elevation_gain_meters REAL NOT NULL,route_format TEXT NOT NULL,route_mime TEXT NOT NULL,route_size INTEGER NOT NULL,route_blob_cid TEXT NOT NULL,route_record_cid TEXT NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(space,did,collection,rkey))`,
		`CREATE TABLE IF NOT EXISTS rebuild_cheers(space TEXT NOT NULL,did TEXT NOT NULL,collection TEXT NOT NULL,rkey TEXT NOT NULL,subject_space TEXT NOT NULL,subject_did TEXT NOT NULL,subject_collection TEXT NOT NULL,subject_rkey TEXT NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(space,did,collection,rkey))`,
		`DROP TABLE IF EXISTS projection_recovery`,
		`DROP TABLE IF EXISTS projection_journal`,
		`DROP TABLE IF EXISTS projection_budget`,
		`DROP TABLE IF EXISTS projection_shadow`,
		`DELETE FROM rebuild_activities`,
		`DELETE FROM rebuild_cheers`,
	} {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (a *App) projectionState(cursor uint64, connected bool, message string) {
	a.syncMu.Lock()
	a.syncState = SyncState{Cursor: cursor, Connected: connected, Error: message}
	a.syncMu.Unlock()
}

func (a *App) projectionCursor(ctx context.Context) (uint64, error) {
	var cursor uint64
	err := a.store.DB.QueryRowContext(ctx, "SELECT cursor FROM checkpoint WHERE id=1").Scan(&cursor)
	return cursor, err
}

func (a *App) projectionRebuilding(ctx context.Context) (bool, error) {
	var rebuilding bool
	err := a.store.DB.QueryRowContext(ctx, "SELECT rebuild_at<>0 FROM checkpoint WHERE id=1").Scan(&rebuilding)
	return rebuilding, err
}

func (a *App) runProjection(ctx context.Context) error {
	parentCtx := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cursor, err := a.projectionCursor(ctx)
	if err != nil {
		return err
	}
	a.projectionState(cursor, false, "")
	slog.Info("projection starting", "cursor", cursor, "sync_url", a.cfg.SyncURL)
	wake := make(chan struct{}, 1)
	errorsCh := make(chan error, 2)
	var workers sync.WaitGroup
	workers.Add(2)
	go func() {
		defer workers.Done()
		errorsCh <- a.projectionStream(ctx, wake)
	}()
	go func() {
		defer workers.Done()
		errorsCh <- a.projectionRebuilds(ctx, wake)
	}()
	err = <-errorsCh
	cancel()
	workers.Wait()
	cursor, cursorErr := a.projectionCursor(context.WithoutCancel(ctx))
	if err == nil && cursorErr != nil {
		err = cursorErr
	}
	if parentCtx.Err() != nil {
		a.projectionState(cursor, false, "")
		slog.Info("projection stopped", "cursor", cursor)
		return nil
	}
	if err == nil {
		err = errors.New("projection stream stopped unexpectedly")
	}
	slog.Error("projection stopped", "cursor", cursor, "err", err)
	a.projectionState(cursor, false, "Synchronization stopped: "+err.Error())
	return err
}

func (a *App) projectionStream(ctx context.Context, wake chan<- struct{}) error {
	for {
		cursor, err := a.projectionCursor(ctx)
		if err != nil {
			return errors.New("cannot read projection checkpoint")
		}
		client, err := jetstream.Subscribe(a.cfg.SyncURL, jetstream.WithSpaces(),
			jetstream.WithAfterSeq(cursor), jetstream.WithCollections([]string{a.cfg.ActivityCollection, a.cfg.CheerCollection}),
			jetstream.WithRawRecords(), jetstream.WithRawRecordCIDs(), jetstream.WithDownloadConcurrency(2),
			jetstream.WithMaxDownloadAttempts(2))
		if err != nil {
			return errors.New("invalid archive client configuration")
		}
		monitorCtx, stopMonitor := context.WithCancel(ctx)
		monitorDone := make(chan struct{})
		go func() {
			defer close(monitorDone)
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-monitorCtx.Done():
					return
				case <-ticker.C:
					a.syncMu.Lock()
					a.syncState.Connected = client.Stats().LiveConnected
					if a.syncState.Connected && a.syncState.Error == projectionUnavailableMessage {
						a.syncState.Error = ""
					}
					a.syncMu.Unlock()
				}
			}
		}()
		var streamErr error
		for batch, eventErr := range client.Events(ctx) {
			if eventErr != nil {
				streamErr = eventErr
				break
			}
			if batch == nil {
				streamErr = errors.New("empty archive batch")
				break
			}
			for _, event := range batch.Events() {
				if event.Seq < cursor {
					stopMonitor()
					<-monitorDone
					_ = client.Close() // Preserve the archive failure while stopping the client.
					return errors.New("archive sequence moved backwards")
				}
				if err := a.applyProjectionEvent(ctx, event); err != nil {
					stopMonitor()
					<-monitorDone
					_ = client.Close() // Preserve the projection failure while stopping the client.
					return err
				}
				cursor = event.Seq
				a.projectionState(cursor, client.Stats().LiveConnected, "")
				select {
				case wake <- struct{}{}:
				default:
				}
			}
		}
		stopMonitor()
		<-monitorDone
		_ = client.Close() // The stream result determines whether to reconnect.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Never let the SDK skip a failed archive block. Retry only recognized transport failures,
		// always from the last committed event. Decode/protocol failures stop the projection.
		if streamErr != nil && !projectionTemporary(streamErr) {
			return fmt.Errorf("archive protocol or data is invalid; synchronization requires operator attention: %w", streamErr)
		}
		slog.Debug("projection stream reconnecting", "cursor", cursor, "err", streamErr)
		a.projectionState(cursor, false, projectionUnavailableMessage)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

func validateProjectionEvent(event jetstream.Event) error {
	if event.Seq == 0 || event.Seq > math.MaxInt64 {
		return errors.New("invalid archive sequence")
	}
	payloads := 0
	for _, present := range []bool{event.Commit != nil, event.Account != nil, event.Identity != nil, event.Sync != nil, event.Scope != nil} {
		if present {
			payloads++
		}
	}
	if payloads != 1 {
		return errors.New("invalid archive envelope")
	}
	if event.Space != "" {
		if _, err := syntax.ParseSpaceRef(event.Space); err != nil {
			return errors.New("invalid scoped archive address")
		}
	}
	if event.Kind != jetstream.KindScope || event.Scope == nil || event.Scope.Operation != "spaceDeleted" {
		if _, err := syntax.ParseDID(event.DID); err != nil {
			return errors.New("invalid archive author")
		}
	}
	switch event.Kind {
	case jetstream.KindCommit:
		if event.Commit == nil {
			return errors.New("missing archive commit")
		}
		if _, err := syntax.ParseNSID(event.Commit.Collection); err != nil {
			return errors.New("invalid archive collection")
		}
		if _, err := syntax.ParseRecordKey(event.Commit.Rkey); err != nil {
			return errors.New("invalid archive record key")
		}
		switch event.Commit.Operation {
		case jetstream.OpCreate, jetstream.OpUpdate:
			if len(event.Commit.RecordCBOR) == 0 || event.Commit.CID == "" {
				return errors.New("missing raw archive record")
			}
		case jetstream.OpDelete:
		default:
			return errors.New("invalid archive commit operation")
		}
	case jetstream.KindAccount:
		if event.Account == nil || event.Account.DID != event.DID {
			return errors.New("invalid account envelope")
		}
	case jetstream.KindIdentity:
		if event.Identity == nil || event.Identity.DID != event.DID {
			return errors.New("invalid identity envelope")
		}
	case jetstream.KindSync:
		if event.Sync == nil || event.Sync.DID != event.DID {
			return errors.New("invalid sync envelope")
		}
	case jetstream.KindScope:
		if event.Scope == nil || event.Space == "" {
			return errors.New("invalid scope envelope")
		}
		if event.Scope.Operation != "repoRemoved" && event.Scope.Operation != "spaceDeleted" {
			return errors.New("invalid scope operation")
		}
		if event.Scope.Operation == "spaceDeleted" && event.DID != "" {
			return errors.New("space deletion has an author")
		}
	default:
		return errors.New("unknown archive event kind")
	}
	return nil
}

func projectionNumber(value any) (float64, bool) {
	switch number := value.(type) {
	case int64:
		return float64(number), true
	case uint64:
		return float64(number), true
	case float64:
		return number, true
	default:
		return 0, false
	}
}

func decodeProjectionRecord(raw []byte, recordCID, collection string) (map[string]any, cid.Cid, bool) {
	decodedCID, err := cid.Decode(recordCID)
	if err != nil {
		return nil, cid.Undef, false
	}
	prefix := decodedCID.Prefix()
	if prefix.Version != 1 || prefix.Codec != cid.DagCBOR || prefix.MhType != multihash.SHA2_256 || prefix.MhLength != 32 {
		return nil, cid.Undef, false
	}
	actual, err := prefix.Sum(raw)
	if err != nil || !actual.Equals(decodedCID) {
		return nil, cid.Undef, false
	}
	value, err := atdata.UnmarshalCBOR(raw)
	if err != nil || value["$type"] != collection {
		return nil, cid.Undef, false
	}
	return value, decodedCID, true
}

func projectionActivity(raw []byte, recordCID, collection string) (Activity, bool) {
	value, decodedCID, ok := decodeProjectionRecord(raw, recordCID, collection)
	if !ok {
		return Activity{}, false
	}
	title, ok := value["title"].(string)
	if !ok || !utf8.ValidString(title) || strings.TrimSpace(title) == "" || utf8.RuneCountInString(title) > maxTitleRunes {
		return Activity{}, false
	}
	sport, ok := value["sport"].(string)
	if !ok || !validSport(sport) {
		return Activity{}, false
	}
	description := ""
	if rawDescription, present := value["description"]; present {
		description, ok = rawDescription.(string)
		if !ok || !utf8.ValidString(description) || utf8.RuneCountInString(description) > maxDescriptionRunes {
			return Activity{}, false
		}
	}
	startedRaw, ok := value["startedAt"].(string)
	if !ok {
		return Activity{}, false
	}
	started, err := time.Parse(time.RFC3339Nano, startedRaw)
	if err != nil {
		return Activity{}, false
	}
	started = started.UTC()
	if started.Year() < 0 || started.Year() > 9999 {
		return Activity{}, false
	}
	duration, ok := projectionNumber(value["durationSeconds"])
	if !ok || duration < 0 || math.IsNaN(duration) || math.IsInf(duration, 0) || duration > 10*365*24*3600 {
		return Activity{}, false
	}
	distance, ok := projectionNumber(value["distanceMeters"])
	if !ok || distance < 0 || math.IsNaN(distance) || math.IsInf(distance, 0) || distance > 1e8 {
		return Activity{}, false
	}
	elevation, ok := projectionNumber(value["elevationGainMeters"])
	if !ok || elevation < 0 || math.IsNaN(elevation) || math.IsInf(elevation, 0) || elevation > 1e6 {
		return Activity{}, false
	}
	format, ok := value["routeFormat"].(string)
	if !ok || !validRouteFormat(format) {
		return Activity{}, false
	}
	route, ok := value["route"].(atdata.Blob)
	if !ok || route.MimeType != routeMIME(format) || route.Size <= 0 || route.Size > maxRouteBytes {
		return Activity{}, false
	}
	blobCID, err := rawBlobCID(route.Ref.String())
	if err != nil {
		return Activity{}, false
	}
	return Activity{
		Title: title, Sport: sport, Description: description,
		StartedAt:       started.Format("2006-01-02T15:04:05.000000000Z"),
		DurationSeconds: int64(duration), DistanceMeters: distance,
		ElevationGainMeters: elevation, RouteFormat: format,
		RouteMIMEType: route.MimeType, RouteSize: route.Size,
		RouteBlobCID: blobCID.String(), RouteRecordCID: decodedCID.String(),
	}, true
}

type Cheer struct {
	Space, DID, Collection, Rkey                             string
	SubjectSpace, SubjectDID, SubjectCollection, SubjectRkey string
	CreatedAt                                                string
}

func projectionCheer(raw []byte, recordCID, cheerCollection, activityCollection string) (Cheer, bool) {
	value, _, ok := decodeProjectionRecord(raw, recordCID, cheerCollection)
	if !ok {
		return Cheer{}, false
	}
	subject, ok := value["subject"].(string)
	if !ok {
		return Cheer{}, false
	}
	uri, err := syntax.ParseSpaceURI(subject)
	if err != nil || uri.Repo() == "" || uri.Collection().String() != activityCollection || uri.RecordKey() == "" {
		return Cheer{}, false
	}
	createdRaw, ok := value["createdAt"].(string)
	if !ok {
		return Cheer{}, false
	}
	created, err := time.Parse(time.RFC3339Nano, createdRaw)
	if err != nil {
		return Cheer{}, false
	}
	created = created.UTC()
	if created.Year() < 0 || created.Year() > 9999 {
		return Cheer{}, false
	}
	return Cheer{
		SubjectSpace: uri.SpaceRef().String(), SubjectDID: uri.Repo().String(),
		SubjectCollection: uri.Collection().String(), SubjectRkey: uri.RecordKey().String(),
		CreatedAt: created.Format("2006-01-02T15:04:05.000000000Z"),
	}, true
}

func (a *App) applyProjectionEvent(ctx context.Context, event jetstream.Event) error {
	if err := validateProjectionEvent(event); err != nil {
		return err
	}
	// Inactive/deleted/reset publication cannot race a protected response.
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	tx, err := a.store.DB.BeginTx(ctx, nil)
	if err != nil {
		return errors.New("cannot begin projection transaction")
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	var cursor uint64
	if err := tx.QueryRowContext(ctx, "SELECT cursor FROM checkpoint WHERE id=1").Scan(&cursor); err != nil {
		return errors.New("cannot read projection cursor")
	}
	if event.Seq <= cursor {
		return nil
	}
	if err := a.foldProjection(ctx, tx, "activities", "cheers", event); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE checkpoint SET cursor=? WHERE id=1", event.Seq); err != nil {
		return errors.New("cannot save projection cursor")
	}
	if err := tx.Commit(); err != nil {
		return errors.New("cannot commit projection event")
	}
	return nil
}

func (a *App) foldProjection(ctx context.Context, tx *sql.Tx, activitiesTable, cheersTable string, event jetstream.Event) error {
	rebuilding := activitiesTable == "rebuild_activities"
	exec := func(query string, args ...any) error {
		if _, err := tx.ExecContext(ctx, query, args...); err != nil {
			return errors.New("cannot persist projection state")
		}
		return nil
	}
	pruneRouteCache := func() error {
		if rebuilding {
			return nil
		}
		return exec(`DELETE FROM route_geometry WHERE blob_cid NOT IN (SELECT route_blob_cid FROM activities)
			AND blob_cid NOT IN (SELECT route_blob_cid FROM rebuild_activities)`)
	}
	deleteActivityCheers := func(space, did, collection, rkey string) error {
		return exec("DELETE FROM "+cheersTable+" WHERE subject_space=? AND subject_did=? AND subject_collection=? AND subject_rkey=?",
			space, did, collection, rkey)
	}
	spaceOwner := func(space string) (string, bool, error) {
		var owner string
		err := tx.QueryRowContext(ctx, "SELECT owner FROM spaces WHERE space=?", space).Scan(&owner)
		if errors.Is(err, sql.ErrNoRows) {
			return "", false, nil
		}
		if err != nil {
			return "", false, errors.New("cannot read managed space")
		}
		return owner, true, nil
	}
	authorDeleted := func(did string) (bool, error) {
		if rebuilding {
			return false, nil
		}
		if err := exec("INSERT OR IGNORE INTO author_state(did) VALUES(?)", did); err != nil {
			return false, err
		}
		var deleted bool
		if err := tx.QueryRowContext(ctx, "SELECT deleted FROM author_state WHERE did=?", did).Scan(&deleted); err != nil {
			return false, errors.New("cannot read author state")
		}
		return deleted, nil
	}
	switch event.Kind {
	case jetstream.KindCommit:
		if event.Space == "" || event.Commit == nil {
			return nil
		}
		owner, managed, err := spaceOwner(event.Space)
		if err != nil {
			return err
		}
		if !managed {
			return nil
		}
		switch event.Commit.Collection {
		case a.cfg.ActivityCollection:
			key := []any{event.Space, event.DID, event.Commit.Collection, event.Commit.Rkey}
			// Even an invalid or non-owner replacement must remove its old projected value.
			if err := exec("DELETE FROM "+activitiesTable+" WHERE space=? AND did=? AND collection=? AND rkey=?", key...); err != nil {
				return err
			}
			if event.Commit.Operation == jetstream.OpDelete || owner != event.DID {
				if err := deleteActivityCheers(event.Space, event.DID, event.Commit.Collection, event.Commit.Rkey); err != nil {
					return err
				}
				if event.Commit.Operation == jetstream.OpDelete {
					return pruneRouteCache()
				}
				return nil
			}
			activity, valid := projectionActivity(event.Commit.RecordCBOR, event.Commit.CID, a.cfg.ActivityCollection)
			if !valid {
				return deleteActivityCheers(event.Space, event.DID, event.Commit.Collection, event.Commit.Rkey)
			}
			deleted, err := authorDeleted(event.DID)
			if err != nil {
				return err
			}
			if deleted {
				if err := deleteActivityCheers(event.Space, event.DID, event.Commit.Collection, event.Commit.Rkey); err != nil {
					return err
				}
				return pruneRouteCache()
			}
			return exec("INSERT INTO "+activitiesTable+`(space,did,collection,rkey,title,sport,description,started_at,duration_seconds,distance_meters,elevation_gain_meters,route_format,route_mime,route_size,route_blob_cid,route_record_cid,created_at)
			VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
				event.Space, event.DID, event.Commit.Collection, event.Commit.Rkey,
				activity.Title, activity.Sport, activity.Description, activity.StartedAt,
				activity.DurationSeconds, activity.DistanceMeters, activity.ElevationGainMeters,
				activity.RouteFormat, activity.RouteMIMEType, activity.RouteSize,
				activity.RouteBlobCID, activity.RouteRecordCID, time.Now().UTC().Format(time.RFC3339Nano))
		case a.cfg.CheerCollection:
			key := []any{event.Space, event.DID, event.Commit.Collection, event.Commit.Rkey}
			if err := exec("DELETE FROM "+cheersTable+" WHERE space=? AND did=? AND collection=? AND rkey=?", key...); err != nil {
				return err
			}
			if event.Commit.Operation == jetstream.OpDelete || owner != event.DID {
				return nil
			}
			cheer, valid := projectionCheer(event.Commit.RecordCBOR, event.Commit.CID, a.cfg.CheerCollection, a.cfg.ActivityCollection)
			if !valid {
				return nil
			}
			cheer.Space, cheer.DID, cheer.Collection, cheer.Rkey = event.Space, event.DID, event.Commit.Collection, event.Commit.Rkey
			if cheer.SubjectDID == cheer.DID {
				return nil
			}
			deleted, err := authorDeleted(event.DID)
			if err != nil {
				return err
			}
			if deleted {
				return nil
			}
			return exec("INSERT OR REPLACE INTO "+cheersTable+`(space,did,collection,rkey,subject_space,subject_did,subject_collection,subject_rkey,created_at)
				VALUES(?,?,?,?,?,?,?,?,?)`,
				cheer.Space, cheer.DID, cheer.Collection, cheer.Rkey,
				cheer.SubjectSpace, cheer.SubjectDID, cheer.SubjectCollection, cheer.SubjectRkey, cheer.CreatedAt)
		default:
			return nil
		}
	case jetstream.KindSync:
		if event.Space != "" {
			if err := exec("DELETE FROM "+activitiesTable+" WHERE space=? AND did=?", event.Space, event.DID); err != nil {
				return err
			}
			if err := exec("DELETE FROM "+cheersTable+" WHERE (space=? AND did=?) OR (subject_space=? AND subject_did=?)",
				event.Space, event.DID, event.Space, event.DID); err != nil {
				return err
			}
			return pruneRouteCache()
		}
	case jetstream.KindScope:
		if event.Scope.Operation == "repoRemoved" {
			if err := exec("DELETE FROM "+activitiesTable+" WHERE space=? AND did=?", event.Space, event.DID); err != nil {
				return err
			}
			if err := exec("DELETE FROM "+cheersTable+" WHERE (space=? AND did=?) OR (subject_space=? AND subject_did=?)",
				event.Space, event.DID, event.Space, event.DID); err != nil {
				return err
			}
			return pruneRouteCache()
		}
		if err := exec("DELETE FROM "+activitiesTable+" WHERE space=?", event.Space); err != nil {
			return err
		}
		if err := exec("DELETE FROM "+cheersTable+" WHERE space=? OR subject_space=?", event.Space, event.Space); err != nil {
			return err
		}
		if !rebuilding {
			for _, query := range []string{
				"INSERT OR IGNORE INTO sync_deleted_spaces(space) VALUES(?)",
				"DELETE FROM spaces WHERE space=?",
			} {
				if err := exec(query, event.Space); err != nil {
					return err
				}
			}
			return pruneRouteCache()
		}
	case jetstream.KindAccount:
		if event.Space != "" {
			return nil
		}
		if rebuilding {
			if !event.Account.Active && event.Account.Status == "deleted" {
				if err := exec("DELETE FROM "+activitiesTable+" WHERE did=?", event.DID); err != nil {
					return err
				}
				return exec("DELETE FROM "+cheersTable+" WHERE did=? OR subject_did=?", event.DID, event.DID)
			}
			return nil
		}
		if event.Account.Active {
			var active, deleted bool
			err := tx.QueryRowContext(ctx, "SELECT active,deleted FROM author_state WHERE did=?", event.DID).Scan(&active, &deleted)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return errors.New("cannot read author lifecycle")
			}
			if !active || deleted {
				if err := exec(`UPDATE checkpoint SET rebuild_at=? WHERE id=1 AND
					(EXISTS(SELECT 1 FROM spaces WHERE owner=?) OR EXISTS(SELECT 1 FROM activities WHERE did=?))`, event.Seq, event.DID, event.DID); err != nil {
					return err
				}
			}
			return exec(`INSERT INTO author_state(did,active,deleted) VALUES(?,1,0)
				ON CONFLICT(did) DO UPDATE SET active=1,deleted=0`, event.DID)
		}
		deleted := event.Account.Status == "deleted"
		if err := exec(`INSERT INTO author_state(did,active,deleted) VALUES(?,0,?)
			ON CONFLICT(did) DO UPDATE SET active=0,deleted=excluded.deleted`, event.DID, deleted); err != nil {
			return err
		}
		if deleted {
			if err := exec("DELETE FROM activities WHERE did=?", event.DID); err != nil {
				return err
			}
			if err := exec("DELETE FROM cheers WHERE did=? OR subject_did=?", event.DID, event.DID); err != nil {
				return err
			}
			return pruneRouteCache()
		}
	case jetstream.KindIdentity:
		if rebuilding || event.Identity.Handle == "" {
			return nil
		}
		handle, err := syntax.ParseHandle(event.Identity.Handle)
		if err != nil {
			return errors.New("invalid archive identity handle")
		}
		return exec("UPDATE spaces SET handle=? WHERE owner=?", handle.String(), event.DID)
	}
	return nil
}

var errProjectionRebuildChanged = errors.New("history rebuild was restarted by a newer activation")

func (a *App) beginProjectionRebuild(ctx context.Context) (uint64, error) {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	tx, err := a.store.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	var trigger uint64
	if err := tx.QueryRowContext(ctx, "SELECT rebuild_at FROM checkpoint WHERE id=1").Scan(&trigger); err != nil {
		return 0, err
	}
	if trigger != 0 {
		for _, table := range []string{"rebuild_activities", "rebuild_cheers"} {
			if _, err := tx.ExecContext(ctx, "DELETE FROM "+table); err != nil {
				return 0, err
			}
		}
	}
	return trigger, tx.Commit()
}

func (a *App) projectionRebuilds(ctx context.Context, wake <-chan struct{}) error {
	for {
		trigger, err := a.beginProjectionRebuild(ctx)
		if err != nil {
			return err
		}
		if trigger != 0 {
			err = a.replayProjectionHistory(ctx, trigger)
			if errors.Is(err, errProjectionRebuildChanged) || err == nil {
				continue
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !projectionTemporary(err) {
				return errors.New("history rebuild failed: invalid archive data or local persistence failure; all feeds remain paused")
			}
			a.syncMu.Lock()
			a.syncState.Error = "Activities are temporarily unavailable while the app updates its saved copy. Reload the page to check again."
			a.syncMu.Unlock()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
		case <-time.After(2 * time.Second):
		}
	}
}

func (a *App) applyRebuildEvent(ctx context.Context, trigger uint64, event jetstream.Event) error {
	// Replay may overtake the normal stream. Advance lifecycle, catalogue and cursor
	// through the same canonical fold before counting this event as replay coverage.
	if err := a.applyProjectionEvent(ctx, event); err != nil {
		return err
	}
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	tx, err := a.store.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	var current uint64
	if err := tx.QueryRowContext(ctx, "SELECT rebuild_at FROM checkpoint WHERE id=1").Scan(&current); err != nil {
		return err
	}
	if current != trigger {
		return errProjectionRebuildChanged
	}
	if err := a.foldProjection(ctx, tx, "rebuild_activities", "rebuild_cheers", event); err != nil {
		return err
	}
	return tx.Commit()
}

func (a *App) replayProjectionHistory(ctx context.Context, trigger uint64) error {
	// Sealed history alone omits the active segment. Keep the real live cutover
	// and publish only once delivered coverage catches the moving canonical cursor.
	client, err := jetstream.Subscribe(a.cfg.SyncURL, jetstream.WithAfterSeq(0), jetstream.WithSpaces(),
		jetstream.WithCollections([]string{a.cfg.ActivityCollection, a.cfg.CheerCollection}), jetstream.WithRawRecords(),
		jetstream.WithRawRecordCIDs(), jetstream.WithDownloadConcurrency(2),
		jetstream.WithMaxDownloadAttempts(2))
	if err != nil {
		return errors.New("cannot create history replay client")
	}
	defer func() { _ = client.Close() }() // Replay completion or failure determines the result.
	replayCtx, stop := context.WithCancel(ctx)
	defer stop()
	var covered atomic.Uint64
	result := make(chan error, 1)
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-replayCtx.Done():
				return
			case <-ticker.C:
				stats := client.Stats()
				// PlannedThrough accounts for sparse sealed pages only after their
				// callbacks return; live coverage comes from committed replay events.
				coverage := max(covered.Load(), stats.PlannedThrough)
				if !stats.LiveConnected {
					continue
				}
				published, err := a.publishProjectionRebuild(replayCtx, trigger, coverage)
				if published || err != nil {
					result <- err
					stop()
					return
				}
			}
		}
	}()
	defer func() { stop(); <-monitorDone }()
	var streamErr error
	for batch, eventErr := range client.Events(replayCtx) {
		if eventErr != nil {
			streamErr = eventErr
			break
		}
		if batch == nil {
			streamErr = errors.New("empty history replay batch")
			break
		}
		for _, event := range batch.Events() {
			if event.Seq < covered.Load() {
				streamErr = errors.New("history archive sequence moved backwards")
				break
			}
			if err := a.applyRebuildEvent(replayCtx, trigger, event); err != nil {
				streamErr = err
				break
			}
			covered.Store(event.Seq)
		}
		if streamErr != nil {
			break
		}
	}
	stop()
	<-monitorDone
	select {
	case err := <-result:
		return err
	default:
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if streamErr != nil {
		return streamErr
	}
	return errors.New("history replay ended before catching the current cursor")
}

func (a *App) publishProjectionRebuild(ctx context.Context, trigger, covered uint64) (bool, error) {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	tx, err := a.store.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	var current, cursor uint64
	if err := tx.QueryRowContext(ctx, "SELECT rebuild_at,cursor FROM checkpoint WHERE id=1").Scan(&current, &cursor); err != nil {
		return false, err
	}
	if current != trigger || trigger == 0 {
		return false, errProjectionRebuildChanged
	}
	if covered < cursor || covered < trigger {
		return false, nil
	}
	for _, statement := range []string{
		"DELETE FROM activities",
		`INSERT INTO activities(space,did,collection,rkey,title,sport,description,started_at,duration_seconds,distance_meters,elevation_gain_meters,route_format,route_mime,route_size,route_blob_cid,route_record_cid,created_at)
		 SELECT p.space,p.did,p.collection,p.rkey,p.title,p.sport,p.description,p.started_at,p.duration_seconds,p.distance_meters,p.elevation_gain_meters,p.route_format,p.route_mime,p.route_size,p.route_blob_cid,p.route_record_cid,p.created_at FROM rebuild_activities p
		 JOIN spaces s ON s.space=p.space AND s.owner=p.did
		 JOIN author_state a ON a.did=p.did AND a.deleted=0`,
		"DELETE FROM cheers",
		`INSERT INTO cheers(space,did,collection,rkey,subject_space,subject_did,subject_collection,subject_rkey,created_at)
		 SELECT c.space,c.did,c.collection,c.rkey,c.subject_space,c.subject_did,c.subject_collection,c.subject_rkey,c.created_at FROM rebuild_cheers c
		 JOIN spaces s ON s.space=c.space AND s.owner=c.did
		 JOIN author_state ca ON ca.did=c.did AND ca.deleted=0
		 JOIN activities a ON a.space=c.subject_space AND a.did=c.subject_did AND a.collection=c.subject_collection AND a.rkey=c.subject_rkey
		 WHERE c.did<>c.subject_did`,
		"UPDATE checkpoint SET rebuild_at=0 WHERE id=1",
		"DELETE FROM rebuild_activities",
		"DELETE FROM rebuild_cheers",
	} {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
