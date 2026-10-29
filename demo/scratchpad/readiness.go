package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/syntax"
	spacesyncapi "github.com/bluesky-social/space-sync/api/spacesync"
)

var errArchiveStarting = errors.New("space-sync has not published its archive identity")
var errArchiveChanged = errors.New("the saved projection belongs to a different archive; restore the matching app and archive data")

type importProof struct {
	space   string
	token   string
	through uint64
}

func (a *App) fetchImportStatus(ctx context.Context) (string, []importProof, error) {
	var archiveID, cursor, previous string
	var proofs []importProof
	seenCursors := make(map[string]bool)
	for {
		root, err := url.Parse(a.cfg.SyncURL)
		if err != nil {
			return "", nil, err
		}
		root.Path = "/xrpc/network.bsky.spacesync.getStatus"
		query := url.Values{"limit": {"1000"}}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		root.RawQuery = query.Encode()
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, root.String(), nil)
		if err != nil {
			return "", nil, err
		}
		response, err := a.syncClient.Do(request)
		if err != nil {
			return "", nil, err
		}
		var page spacesyncapi.SpacesyncGetStatus_Output
		func() {
			defer func() { _ = response.Body.Close() }()
			if response.StatusCode != http.StatusOK {
				err = &atclient.APIError{StatusCode: response.StatusCode}
				return
			}
			limited := &io.LimitedReader{R: response.Body, N: (4 << 20) + 1}
			decoder := json.NewDecoder(limited)
			err = decoder.Decode(&page)
			if err == nil {
				var extra any
				if decoder.Decode(&extra) != io.EOF {
					err = errors.New("invalid space-sync status response")
				}
			}
			if limited.N == 0 {
				err = errors.New("space-sync status response is too large")
			}
		}()
		if err != nil {
			return "", nil, err
		}
		if page.ArchiveId == nil || *page.ArchiveId == "" {
			return "", nil, errArchiveStarting
		}
		if len(*page.ArchiveId) > 256 || (archiveID != "" && archiveID != *page.ArchiveId) {
			return "", nil, errors.New("archive identity changed during status pagination")
		}
		archiveID = *page.ArchiveId
		if len(page.Sources) > 1000 {
			return "", nil, errors.New("too many space-sync sources in one page")
		}
		for _, source := range page.Sources {
			if _, err := syntax.ParseSpaceRef(source.Space); err != nil || source.Space <= previous {
				return "", nil, errors.New("invalid source ordering in space-sync status")
			}
			previous = source.Space
			if source.InitialImportThrough == nil && source.InitialImportToken == nil {
				continue
			}
			if source.InitialImportThrough == nil || source.InitialImportToken == nil || *source.InitialImportToken == "" || len(*source.InitialImportToken) > 256 {
				return "", nil, errors.New("invalid initial import proof")
			}
			through, err := strconv.ParseUint(*source.InitialImportThrough, 10, 63)
			if err != nil || through > math.MaxInt64 {
				return "", nil, errors.New("invalid initial import cursor")
			}
			proofs = append(proofs, importProof{space: source.Space, token: *source.InitialImportToken, through: through})
		}
		if page.Cursor == nil {
			break
		}
		if *page.Cursor == "" || len(*page.Cursor) > 8192 || seenCursors[*page.Cursor] {
			return "", nil, errors.New("invalid space-sync status cursor")
		}
		cursor = *page.Cursor
		seenCursors[cursor] = true
	}
	return archiveID, proofs, nil
}

func (a *App) refreshImports(ctx context.Context) error {
	archiveID, proofs, err := a.fetchImportStatus(ctx)
	if err != nil {
		return err
	}
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	tx, err := a.store.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	var saved string
	if err := tx.QueryRowContext(ctx, "SELECT archive_id FROM checkpoint WHERE id=1").Scan(&saved); err != nil {
		return err
	}
	if saved != "" && saved != archiveID {
		return errArchiveChanged
	}
	if saved == "" {
		if _, err := tx.ExecContext(ctx, "UPDATE checkpoint SET archive_id=? WHERE id=1", archiveID); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM space_imports"); err != nil {
		return err
	}
	for _, proof := range proofs {
		if _, err := tx.ExecContext(ctx, `INSERT INTO space_imports(space,token,through_seq)
SELECT ?,?,? WHERE EXISTS(SELECT 1 FROM spaces WHERE space=?)`, proof.space, proof.token, proof.through, proof.space); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (a *App) clearImports(ctx context.Context) error {
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	_, err := a.store.DB.ExecContext(ctx, "DELETE FROM space_imports")
	return err
}

func (a *App) monitorImports(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		err := a.refreshImports(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if !projectionTemporary(err) {
				return fmt.Errorf("cannot track initial imports: %w", err)
			}
			if clearErr := a.clearImports(ctx); clearErr != nil {
				return clearErr
			}
		}
		a.syncMu.Lock()
		if err != nil {
			a.syncState.SourceError = "space-sync is temporarily unavailable. The editor remains locked until synchronization is confirmed."
		} else {
			a.syncState.SourceError = ""
		}
		a.syncMu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Callers hold policyMu while deciding whether a page or mutation is allowed.
func (a *App) projectionReady(ctx context.Context, space ManagedSpace) (bool, error) {
	a.syncMu.RLock()
	state := a.syncState
	a.syncMu.RUnlock()
	if !state.Connected || !state.CaughtUp || state.Error != "" || state.SourceError != "" {
		return false, nil
	}
	var ready bool
	err := a.store.DB.QueryRowContext(ctx, `SELECT EXISTS(
SELECT 1 FROM space_imports i JOIN spaces s ON s.space=i.space JOIN checkpoint c ON c.id=1
WHERE s.space=? AND s.owner=? AND c.archive_id<>'' AND c.covered>=i.through_seq AND c.rebuild_token=0
AND NOT EXISTS(SELECT 1 FROM author_state a WHERE a.did=s.owner AND (a.active=0 OR a.deleted=1)))`, space.Space, space.Owner).Scan(&ready)
	return ready, err
}
