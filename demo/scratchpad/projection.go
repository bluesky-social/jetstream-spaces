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
	"time"

	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream"
	"github.com/coder/websocket"
	"github.com/ipfs/go-cid"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/multiformats/go-multihash"
)

func projectionTemporary(err error) bool {
	if errors.Is(err, errArchiveStarting) || strings.HasPrefix(err.Error(), "jetstream: live tail reconnecting: ") {
		return true
	}
	var apiError *atclient.APIError
	if errors.As(err, &apiError) {
		return apiError.StatusCode == 429 || apiError.StatusCode >= 500
	}
	var transportError net.Error
	var responseError *xrpc.Error
	if errors.As(err, &transportError) || errors.As(err, &responseError) {
		return xrpc.IsTransient(err)
	}
	switch websocket.CloseStatus(err) {
	case websocket.StatusNormalClosure, websocket.StatusGoingAway, websocket.StatusNoStatusRcvd,
		websocket.StatusAbnormalClosure, websocket.StatusInternalError, websocket.StatusServiceRestart,
		websocket.StatusTryAgainLater, websocket.StatusBadGateway:
		return true
	}
	return false
}

func (a *App) runProjection(ctx context.Context) error {
	parent := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Bind the projection to the actual archive before accepting any events.
	for {
		err := a.refreshImports(ctx)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return nil
		}
		if !projectionTemporary(err) {
			return err
		}
		a.syncMu.Lock()
		a.syncState.SourceError = "Waiting for space-sync. The editor remains locked until the first import is confirmed."
		a.syncMu.Unlock()
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
	wake := make(chan struct{}, 1)
	results := make(chan error, 3)
	var workers sync.WaitGroup
	for _, run := range []func() error{
		func() error { return a.projectionStream(ctx, wake) },
		func() error { return a.projectionRebuilds(ctx, wake) },
		func() error { return a.monitorImports(ctx) },
	} {
		workers.Add(1)
		go func() { defer workers.Done(); results <- run() }()
	}
	err := <-results
	cancel()
	workers.Wait()
	a.syncMu.Lock()
	a.syncState.Connected = false
	a.syncState.CaughtUp = false
	if parent.Err() == nil {
		a.syncState.Error = "Synchronization stopped. The editor remains locked until the problem is resolved."
	}
	a.syncMu.Unlock()
	if parent.Err() != nil {
		return nil
	}
	if err == nil {
		return errors.New("a synchronization worker stopped unexpectedly")
	}
	return err
}

func (a *App) projectionCheckpoint(ctx context.Context) (cursor, covered, rebuilding uint64, err error) {
	err = a.store.DB.QueryRowContext(ctx, "SELECT cursor,covered,rebuild_token FROM checkpoint WHERE id=1").Scan(&cursor, &covered, &rebuilding)
	return
}

func (a *App) projectionStream(ctx context.Context, wake chan<- struct{}) error {
	for {
		cursor, covered, _, err := a.projectionCheckpoint(ctx)
		if err != nil {
			return err
		}
		client, err := jetstream.Subscribe(a.cfg.SyncURL, jetstream.WithAfterSeq(max(cursor, covered)),
			jetstream.WithCollection(a.cfg.Collection), jetstream.WithRawRecords(), jetstream.WithRawRecordCIDs(), jetstream.WithProgress(),
			jetstream.WithDownloadConcurrency(2), jetstream.WithMaxDownloadAttempts(2))
		if err != nil {
			return err
		}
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
					streamErr = errors.New("archive event sequence moved backwards")
					break
				}
				if err := a.applyProjectionEvent(ctx, event); err != nil {
					streamErr = err
					break
				}
				cursor = event.Seq
				select {
				case wake <- struct{}{}:
				default:
				}
			}
			if streamErr != nil {
				break
			}
			if through, present := batch.Progress(); present {
				if err := a.applyProjectionCoverage(ctx, through); err != nil {
					streamErr = err
					break
				}
				covered = max(covered, through)
			}
			a.syncMu.Lock()
			a.syncState.Cursor, a.syncState.Covered = cursor, covered
			a.syncState.Connected = client.Stats().LiveConnected
			if batch.CaughtUp() {
				a.syncState.CaughtUp = true
				a.syncState.Error = ""
			}
			a.syncMu.Unlock()
		}
		_ = client.Close() // The stream result determines whether to reconnect.
		a.syncMu.Lock()
		a.syncState.Connected = false
		a.syncState.CaughtUp = false
		a.syncState.Error = "Updates are temporarily unavailable. The editor remains locked while the app reconnects."
		a.syncMu.Unlock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if streamErr == nil || !projectionTemporary(streamErr) {
			return fmt.Errorf("archive data or protocol requires attention: %w", streamErr)
		}
		slog.Debug("scratchpad stream reconnecting", "cursor", cursor, "err", streamErr)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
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
			return errors.New("invalid archive record operation")
		}
	case jetstream.KindAccount:
		if event.Account == nil || event.Account.DID != event.DID {
			return errors.New("invalid archive account envelope")
		}
	case jetstream.KindIdentity:
		if event.Identity == nil || event.Identity.DID != event.DID {
			return errors.New("invalid archive identity envelope")
		}
	case jetstream.KindSync:
		if event.Sync == nil || event.Sync.DID != event.DID {
			return errors.New("invalid archive sync envelope")
		}
	case jetstream.KindScope:
		if event.Scope == nil || event.Space == "" || (event.Scope.Operation != "repoRemoved" && event.Scope.Operation != "spaceDeleted") {
			return errors.New("invalid archive scope envelope")
		}
		if event.Scope.Operation == "spaceDeleted" && event.DID != "" {
			return errors.New("space deletion has an author")
		}
	default:
		return errors.New("unknown archive event kind")
	}
	return nil
}

func parseProjectionNote(event jetstream.Event, collection string) (Note, bool) {
	commit := event.Commit
	recordCID, err := cid.Decode(commit.CID)
	if err != nil {
		return Note{}, false
	}
	prefix := recordCID.Prefix()
	if prefix.Version != 1 || prefix.Codec != cid.DagCBOR || prefix.MhType != multihash.SHA2_256 || prefix.MhLength != 32 {
		return Note{}, false
	}
	actual, err := prefix.Sum(commit.RecordCBOR)
	if err != nil || !actual.Equals(recordCID) {
		return Note{}, false
	}
	value, err := atdata.UnmarshalCBOR(commit.RecordCBOR)
	if err != nil || value["$type"] != collection {
		return Note{}, false
	}
	body, ok := value["body"].(atdata.Blob)
	if !ok || body.MimeType != "text/plain" || body.Size < 0 || body.Size > maxNoteBytes {
		return Note{}, false
	}
	blobCID, err := rawBlobCID(body.Ref.String())
	if err != nil {
		return Note{}, false
	}
	updated, ok := value["updatedAt"].(string)
	if !ok {
		return Note{}, false
	}
	stamp, err := time.Parse(time.RFC3339Nano, updated)
	if err != nil || stamp.Year() < 0 || stamp.Year() > 9999 {
		return Note{}, false
	}
	return Note{Space: event.Space, DID: event.DID, Collection: collection, Rkey: commit.Rkey,
		CID: recordCID.String(), BlobCID: blobCID.String(), MIMEType: body.MimeType,
		Size: body.Size, UpdatedAt: stamp.UTC().Format(time.RFC3339Nano)}, true
}

func (a *App) applyProjectionEvent(ctx context.Context, event jetstream.Event) error {
	if err := validateProjectionEvent(event); err != nil {
		return err
	}
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	tx, err := a.store.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	var cursor, covered uint64
	if err := tx.QueryRowContext(ctx, "SELECT cursor,covered FROM checkpoint WHERE id=1").Scan(&cursor, &covered); err != nil {
		return err
	}
	if event.Seq <= max(cursor, covered) {
		return nil
	}
	if err := a.foldProjection(ctx, tx, false, event); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE checkpoint SET cursor=? WHERE id=1", event.Seq); err != nil {
		return err
	}
	return tx.Commit()
}

func (a *App) applyProjectionCoverage(ctx context.Context, through uint64) error {
	if through > math.MaxInt64 {
		return errors.New("archive coverage exceeds supported sequence range")
	}
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	_, err := a.store.DB.ExecContext(ctx, "UPDATE checkpoint SET covered=MAX(covered,?) WHERE id=1", through)
	return err
}

func (a *App) foldProjection(ctx context.Context, tx *sql.Tx, shadow bool, event jetstream.Event) error {
	table, invalid := "notes", "note_errors"
	if shadow {
		table, invalid = "rebuild_notes", "rebuild_note_errors"
	}
	exec := func(query string, args ...any) error { _, err := tx.ExecContext(ctx, query, args...); return err }
	remove := func(where string, args ...any) error {
		if err := exec("DELETE FROM "+table+" WHERE "+where, args...); err != nil {
			return err
		}
		return exec("DELETE FROM "+invalid+" WHERE "+where, args...)
	}
	switch event.Kind {
	case jetstream.KindCommit:
		if event.Space == "" || event.Commit.Collection != a.cfg.Collection || event.Commit.Rkey != noteKey {
			return nil
		}
		var owner string
		err := tx.QueryRowContext(ctx, "SELECT owner FROM spaces WHERE space=?", event.Space).Scan(&owner)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if owner != event.DID {
			return nil
		}
		key := []any{event.Space, event.DID, event.Commit.Collection, event.Commit.Rkey}
		if err := remove("space=? AND did=? AND collection=? AND rkey=?", key...); err != nil {
			return err
		}
		if event.Commit.Operation == jetstream.OpDelete {
			if !shadow {
				return exec("UPDATE spaces SET pending='' WHERE space=? AND pending='deleted'", event.Space)
			}
			return nil
		}
		note, valid := parseProjectionNote(event, a.cfg.Collection)
		if !valid {
			return exec("INSERT INTO "+invalid+"(space,did,collection,rkey) VALUES(?,?,?,?)", key...)
		}
		if !shadow {
			if err := exec("INSERT OR IGNORE INTO author_state(did) VALUES(?)", event.DID); err != nil {
				return err
			}
			var deleted bool
			if err := tx.QueryRowContext(ctx, "SELECT deleted FROM author_state WHERE did=?", event.DID).Scan(&deleted); err != nil {
				return err
			}
			if deleted {
				return nil
			}
			if err := exec("UPDATE spaces SET pending='' WHERE space=? AND pending=?", event.Space, note.CID); err != nil {
				return err
			}
		}
		return exec("INSERT INTO "+table+"(space,did,collection,rkey,cid,blob_cid,mime_type,size,updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
			note.Space, note.DID, note.Collection, note.Rkey, note.CID, note.BlobCID, note.MIMEType, note.Size, note.UpdatedAt)
	case jetstream.KindSync:
		if event.Space != "" {
			return remove("space=? AND did=?", event.Space, event.DID)
		}
	case jetstream.KindScope:
		if event.Scope.Operation == "repoRemoved" {
			return remove("space=? AND did=?", event.Space, event.DID)
		}
		if err := remove("space=?", event.Space); err != nil {
			return err
		}
		if !shadow {
			for _, query := range []string{"INSERT OR IGNORE INTO sync_deleted_spaces(space) VALUES(?)", "DELETE FROM spaces WHERE space=?", "DELETE FROM space_imports WHERE space=?"} {
				if err := exec(query, event.Space); err != nil {
					return err
				}
			}
		}
	case jetstream.KindAccount:
		if event.Space != "" {
			return nil
		}
		if shadow {
			if !event.Account.Active && event.Account.Status == "deleted" {
				return remove("did=?", event.DID)
			}
			return nil
		}
		if event.Account.Active {
			var active, deleted bool
			err := tx.QueryRowContext(ctx, "SELECT active,deleted FROM author_state WHERE did=?", event.DID).Scan(&active, &deleted)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if !active || deleted {
				if err := exec(`UPDATE checkpoint SET next_rebuild_token=next_rebuild_token+1,rebuild_token=next_rebuild_token+1 WHERE id=1 AND
(EXISTS(SELECT 1 FROM spaces WHERE owner=?) OR EXISTS(SELECT 1 FROM notes WHERE did=?))`, event.DID, event.DID); err != nil {
					return err
				}
			}
			return exec("INSERT INTO author_state(did,active,deleted) VALUES(?,1,0) ON CONFLICT(did) DO UPDATE SET active=1,deleted=0", event.DID)
		}
		deleted := event.Account.Status == "deleted"
		if err := exec("INSERT INTO author_state(did,active,deleted) VALUES(?,0,?) ON CONFLICT(did) DO UPDATE SET active=0,deleted=excluded.deleted", event.DID, deleted); err != nil {
			return err
		}
		if deleted {
			return remove("did=?", event.DID)
		}
	case jetstream.KindIdentity:
		if shadow || event.Identity.Handle == "" {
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

var errRebuildChanged = errors.New("a newer account activation restarted history recovery")

func (a *App) projectionRebuilds(ctx context.Context, wake <-chan struct{}) error {
	for {
		_, _, trigger, err := a.projectionCheckpoint(ctx)
		if err != nil {
			return err
		}
		if trigger != 0 {
			err := a.replayProjectionHistory(ctx, trigger)
			if err == nil || errors.Is(err, errRebuildChanged) {
				continue
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !projectionTemporary(err) {
				return fmt.Errorf("history recovery failed; notes remain hidden: %w", err)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
		case <-time.After(time.Second):
		}
	}
}

func (a *App) replayProjectionHistory(ctx context.Context, trigger uint64) error {
	a.policyMu.Lock()
	_, err := a.store.DB.ExecContext(ctx, "DELETE FROM rebuild_notes; DELETE FROM rebuild_note_errors")
	a.policyMu.Unlock()
	if err != nil {
		return err
	}
	client, err := jetstream.Subscribe(a.cfg.SyncURL, jetstream.WithAfterSeq(0), jetstream.WithCollection(a.cfg.Collection),
		jetstream.WithRawRecords(), jetstream.WithRawRecordCIDs(), jetstream.WithProgress(), jetstream.WithDownloadConcurrency(2), jetstream.WithMaxDownloadAttempts(2))
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }() // Replay completion or failure determines the result.
	for batch, eventErr := range client.Events(ctx) {
		if eventErr != nil {
			return eventErr
		}
		if batch == nil {
			return errors.New("empty history replay batch")
		}
		for _, event := range batch.Events() {
			if err := a.applyProjectionEvent(ctx, event); err != nil {
				return err
			}
			a.policyMu.Lock()
			tx, err := a.store.DB.BeginTx(ctx, nil)
			if err == nil {
				var current uint64
				err = tx.QueryRowContext(ctx, "SELECT rebuild_token FROM checkpoint WHERE id=1").Scan(&current)
				if err == nil && current != trigger {
					err = errRebuildChanged
				}
				if err == nil {
					err = a.foldProjection(ctx, tx, true, event)
				}
				if err == nil {
					err = tx.Commit()
				}
				_ = tx.Rollback()
			}
			a.policyMu.Unlock()
			if err != nil {
				return err
			}
		}
		if through, present := batch.Progress(); present && batch.CaughtUp() {
			published, err := a.publishProjectionRebuild(ctx, trigger, through)
			if err != nil {
				return err
			}
			if published {
				return nil
			}
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return errors.New("history replay stopped before its coverage was confirmed")
}

func (a *App) publishProjectionRebuild(ctx context.Context, trigger, through uint64) (bool, error) {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	tx, err := a.store.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	var current, cursor, covered uint64
	if err := tx.QueryRowContext(ctx, "SELECT rebuild_token,cursor,covered FROM checkpoint WHERE id=1").Scan(&current, &cursor, &covered); err != nil {
		return false, err
	}
	if current != trigger {
		return false, errRebuildChanged
	}
	if through < max(cursor, covered) {
		return false, nil
	}
	for _, query := range []string{
		"DELETE FROM notes", "DELETE FROM note_errors",
		`INSERT INTO notes SELECT n.* FROM rebuild_notes n JOIN spaces s ON s.space=n.space AND s.owner=n.did
WHERE NOT EXISTS(SELECT 1 FROM author_state a WHERE a.did=n.did AND a.deleted=1)`,
		`INSERT INTO note_errors SELECT n.* FROM rebuild_note_errors n JOIN spaces s ON s.space=n.space AND s.owner=n.did
WHERE NOT EXISTS(SELECT 1 FROM author_state a WHERE a.did=n.did AND a.deleted=1)`,
		"UPDATE checkpoint SET rebuild_token=0 WHERE id=1",
		"DELETE FROM rebuild_notes", "DELETE FROM rebuild_note_errors",
	} {
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return false, err
		}
	}
	if _, err := tx.ExecContext(ctx, "UPDATE checkpoint SET covered=MAX(covered,?) WHERE id=1", through); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
