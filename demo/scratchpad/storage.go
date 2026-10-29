package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite"
)

type Store struct {
	DB *sql.DB
}

func openStore(dataDir string) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		return nil, fmt.Errorf("create private data directory: %w", err)
	}
	if err := os.Chmod(dataDir, 0700); err != nil {
		return nil, err
	}
	path, err := filepath.Abs(filepath.Join(dataDir, "scratchpad.sqlite"))
	if err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := file.Chmod(0600); err != nil {
		_ = file.Close()
		return nil, err
	}
	if err := file.Close(); err != nil {
		return nil, err
	}
	root := url.URL{Scheme: "file", Path: path}
	root.RawQuery = url.Values{"_pragma": {"busy_timeout(5000)", "journal_mode(WAL)", "foreign_keys(ON)"}}.Encode()
	db, err := sql.Open("sqlite", root.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	_, err = db.Exec(`
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS spaces (
 space TEXT PRIMARY KEY, owner TEXT NOT NULL UNIQUE, handle TEXT NOT NULL DEFAULT '',
 created_at TEXT NOT NULL, pending TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS notes (
 space TEXT NOT NULL, did TEXT NOT NULL, collection TEXT NOT NULL, rkey TEXT NOT NULL,
 cid TEXT NOT NULL, blob_cid TEXT NOT NULL, mime_type TEXT NOT NULL,
 size INTEGER NOT NULL CHECK(size>=0 AND size<=65536), updated_at TEXT NOT NULL,
 PRIMARY KEY(space,did,collection,rkey)
);
CREATE TABLE IF NOT EXISTS rebuild_notes (
 space TEXT NOT NULL, did TEXT NOT NULL, collection TEXT NOT NULL, rkey TEXT NOT NULL,
 cid TEXT NOT NULL, blob_cid TEXT NOT NULL, mime_type TEXT NOT NULL,
 size INTEGER NOT NULL CHECK(size>=0 AND size<=65536), updated_at TEXT NOT NULL,
 PRIMARY KEY(space,did,collection,rkey)
);
CREATE TABLE IF NOT EXISTS note_errors (
 space TEXT NOT NULL, did TEXT NOT NULL, collection TEXT NOT NULL, rkey TEXT NOT NULL,
 PRIMARY KEY(space,did,collection,rkey)
);
CREATE TABLE IF NOT EXISTS rebuild_note_errors (
 space TEXT NOT NULL, did TEXT NOT NULL, collection TEXT NOT NULL, rkey TEXT NOT NULL,
 PRIMARY KEY(space,did,collection,rkey)
);
CREATE TABLE IF NOT EXISTS author_state (
 did TEXT PRIMARY KEY, active INTEGER NOT NULL DEFAULT 1, deleted INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS sync_deleted_spaces (space TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS checkpoint (
 id INTEGER PRIMARY KEY CHECK(id=1), source TEXT NOT NULL, archive_id TEXT NOT NULL DEFAULT '',
 cursor INTEGER NOT NULL DEFAULT 0, covered INTEGER NOT NULL DEFAULT 0,
 rebuild_token INTEGER NOT NULL DEFAULT 0, next_rebuild_token INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS space_imports (
 space TEXT PRIMARY KEY, token TEXT NOT NULL, through_seq INTEGER NOT NULL CHECK(through_seq>=0)
);`)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize scratchpad database: %w", err)
	}
	return &Store{DB: db}, nil
}

func (s *Store) Close() error { return s.DB.Close() }

func (s *Store) bindConfig(ctx context.Context, cfg Config) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	for key, value := range map[string]string{
		"pds_url": cfg.PDSURL, "public_url": cfg.PublicURL,
		"space_type": cfg.SpaceType, "note_collection": cfg.Collection,
	} {
		var saved string
		err := tx.QueryRowContext(ctx, "SELECT value FROM settings WHERE key=?", key).Scan(&saved)
		if errors.Is(err, sql.ErrNoRows) {
			if _, err := tx.ExecContext(ctx, "INSERT INTO settings(key,value) VALUES(?,?)", key, value); err != nil {
				return err
			}
		} else if err != nil {
			return err
		} else if saved != value {
			return fmt.Errorf("%s differs from the saved configuration; use a separate data directory", key)
		}
	}
	if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO checkpoint(id,source) VALUES(1,?)", cfg.SyncURL); err != nil {
		return err
	}
	var source string
	if err := tx.QueryRowContext(ctx, "SELECT source FROM checkpoint WHERE id=1").Scan(&source); err != nil {
		return err
	}
	if source != cfg.SyncURL {
		return errors.New("saved projection belongs to a different space-sync endpoint")
	}
	// Readiness belongs to the running daemon's current import generation.
	if _, err := tx.ExecContext(ctx, "DELETE FROM space_imports"); err != nil {
		return err
	}
	return tx.Commit()
}

// Enrollment can happen after the shared stream passed this space's old rows.
// Replay the archive for the new catalogue before treating local absence as empty.
func (s *Store) registerSpace(ctx context.Context, space ManagedSpace) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	var owner string
	err = tx.QueryRowContext(ctx, "SELECT owner FROM spaces WHERE space=?", space.Space).Scan(&owner)
	if err == nil {
		if owner != space.Owner {
			return errors.New("the space is already registered for another owner")
		}
		if _, err := tx.ExecContext(ctx, "UPDATE spaces SET handle=? WHERE space=?", space.Handle, space.Space); err != nil {
			return err
		}
		return tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO spaces(space,owner,handle,created_at)
VALUES(?,?,?,strftime('%Y-%m-%dT%H:%M:%fZ','now'))`, space.Space, space.Owner, space.Handle); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE checkpoint SET
next_rebuild_token=next_rebuild_token+1,rebuild_token=next_rebuild_token+1 WHERE id=1`); err != nil {
		return err
	}
	return tx.Commit()
}
