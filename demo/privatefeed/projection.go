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

	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream"
	"github.com/coder/websocket"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/xrpc"
)

const projectionUnavailableMessage = "Updates are temporarily unavailable. The app will retry automatically."

func projectionTemporary(err error) bool {
	// Live-tail reconnect churn is recoverable by contract: the SDK only
	// surfaces this prefix for dial/read failures and keeps retrying, while
	// terminal errors (bad cursor, invalid request) are returned separately.
	// Treat every reconnect, not just EOF, as temporary; an abnormal WebSocket
	// close (1006) is the common form on flaky networks.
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
		`CREATE TABLE IF NOT EXISTS rebuild_posts(space TEXT NOT NULL,did TEXT NOT NULL,collection TEXT NOT NULL,rkey TEXT NOT NULL,text TEXT NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(space,did,collection,rkey))`,
		`DROP TABLE IF EXISTS projection_recovery`,
		`DROP TABLE IF EXISTS projection_journal`,
		`DROP TABLE IF EXISTS projection_budget`,
		`DROP TABLE IF EXISTS projection_shadow`,
		`DELETE FROM rebuild_posts`,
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
		client, err := jetstream.Subscribe(a.cfg.SyncURL,
			jetstream.WithAfterSeq(cursor), jetstream.WithCollection(a.cfg.PostCollection),
			jetstream.WithRawRecords(), jetstream.WithDownloadConcurrency(2),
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
			if len(event.Commit.RecordCBOR) == 0 {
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

func projectionRecord(raw []byte, collection string) (text, created string, valid bool) {
	value, err := cbor.UnmarshalNoCopy(raw)
	if err != nil {
		return "", "", false
	}
	record, ok := value.(map[string]any)
	if !ok || record["$type"] != collection {
		return "", "", false
	}
	text, ok = record["text"].(string)
	if !ok || !utf8.ValidString(text) || strings.TrimSpace(text) == "" || utf8.RuneCountInString(text) > 280 {
		return "", "", false
	}
	created, ok = record["createdAt"].(string)
	if !ok {
		return "", "", false
	}
	parsed, err := time.Parse(time.RFC3339Nano, created)
	if err != nil {
		return "", "", false
	}
	parsed = parsed.UTC()
	if parsed.Year() < 0 || parsed.Year() > 9999 {
		return "", "", false
	}
	return text, parsed.Format("2006-01-02T15:04:05.000000000Z"), true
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
	if err := a.foldProjection(ctx, tx, "posts", event); err != nil {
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

func (a *App) foldProjection(ctx context.Context, tx *sql.Tx, table string, event jetstream.Event) error {
	rebuilding := table == "rebuild_posts"
	exec := func(query string, args ...any) error {
		if _, err := tx.ExecContext(ctx, query, args...); err != nil {
			return errors.New("cannot persist projection state")
		}
		return nil
	}
	switch event.Kind {
	case jetstream.KindCommit:
		if event.Space == "" || event.Commit.Collection != a.cfg.PostCollection {
			return nil
		}
		var owner string
		err := tx.QueryRowContext(ctx, "SELECT owner FROM spaces WHERE space=?", event.Space).Scan(&owner)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return errors.New("cannot read managed space")
		}
		key := []any{event.Space, event.DID, event.Commit.Collection, event.Commit.Rkey}
		// Even an invalid or non-owner replacement must remove its old projected value.
		if err := exec("DELETE FROM "+table+" WHERE space=? AND did=? AND collection=? AND rkey=?", key...); err != nil {
			return err
		}
		if event.Commit.Operation == jetstream.OpDelete || owner != event.DID {
			return nil
		}
		text, created, valid := projectionRecord(event.Commit.RecordCBOR, a.cfg.PostCollection)
		if !valid {
			return nil
		}
		if !rebuilding {
			if err := exec("INSERT OR IGNORE INTO author_state(did) VALUES(?)", event.DID); err != nil {
				return err
			}
			var deleted bool
			if err := tx.QueryRowContext(ctx, "SELECT deleted FROM author_state WHERE did=?", event.DID).Scan(&deleted); err != nil {
				return errors.New("cannot read author state")
			}
			if deleted {
				return nil
			}
		}
		return exec("INSERT INTO "+table+"(space,did,collection,rkey,text,created_at) VALUES(?,?,?,?,?,?)", event.Space, event.DID, event.Commit.Collection, event.Commit.Rkey, text, created)
	case jetstream.KindSync:
		if event.Space != "" {
			return exec("DELETE FROM "+table+" WHERE space=? AND did=?", event.Space, event.DID)
		}
	case jetstream.KindScope:
		if event.Scope.Operation == "repoRemoved" {
			return exec("DELETE FROM "+table+" WHERE space=? AND did=?", event.Space, event.DID)
		}
		if err := exec("DELETE FROM "+table+" WHERE space=?", event.Space); err != nil {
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
		}
	case jetstream.KindAccount:
		if event.Space != "" {
			return nil
		}
		if rebuilding {
			if !event.Account.Active && event.Account.Status == "deleted" {
				return exec("DELETE FROM "+table+" WHERE did=?", event.DID)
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
					(EXISTS(SELECT 1 FROM spaces WHERE owner=?) OR EXISTS(SELECT 1 FROM posts WHERE did=?))`, event.Seq, event.DID, event.DID); err != nil {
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
			return exec("DELETE FROM posts WHERE did=?", event.DID)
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
		if _, err := tx.ExecContext(ctx, "DELETE FROM rebuild_posts"); err != nil {
			return 0, err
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
			a.syncState.Error = "Posts are temporarily unavailable while the app updates its saved copy. Reload the page to check again."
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
	if err := a.foldProjection(ctx, tx, "rebuild_posts", event); err != nil {
		return err
	}
	return tx.Commit()
}

func (a *App) replayProjectionHistory(ctx context.Context, trigger uint64) error {
	// Sealed history alone omits the active segment. Keep the real live cutover
	// and publish only once delivered coverage catches the moving canonical cursor.
	client, err := jetstream.Subscribe(a.cfg.SyncURL, jetstream.WithAfterSeq(0),
		jetstream.WithCollection(a.cfg.PostCollection), jetstream.WithRawRecords(),
		jetstream.WithDownloadConcurrency(2), jetstream.WithMaxDownloadAttempts(2))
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
		"DELETE FROM posts",
		`INSERT INTO posts(space,did,collection,rkey,text,created_at)
		 SELECT p.space,p.did,p.collection,p.rkey,p.text,p.created_at FROM rebuild_posts p
		 JOIN spaces s ON s.space=p.space AND s.owner=p.did
		 JOIN author_state a ON a.did=p.did AND a.deleted=0`,
		"UPDATE checkpoint SET rebuild_at=0 WHERE id=1",
		"DELETE FROM rebuild_posts",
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
