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
	path, err := filepath.Abs(filepath.Join(dataDir, "trailfeed.sqlite"))
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := f.Chmod(0600); err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: path}
	u.RawQuery = url.Values{"_pragma": {"busy_timeout(5000)", "journal_mode(WAL)", "foreign_keys(ON)"}}.Encode()
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	// One connection keeps the demo's SQLite transactions serial and bounded.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	_, err = db.Exec(`
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS spaces (
 space TEXT PRIMARY KEY, owner TEXT NOT NULL UNIQUE,
 handle TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS activities (
 space TEXT NOT NULL, did TEXT NOT NULL, collection TEXT NOT NULL,
 rkey TEXT NOT NULL, title TEXT NOT NULL, sport TEXT NOT NULL,
 description TEXT NOT NULL DEFAULT '', started_at TEXT NOT NULL,
 duration_seconds INTEGER NOT NULL, distance_meters REAL NOT NULL,
 elevation_gain_meters REAL NOT NULL, route_format TEXT NOT NULL,
 route_mime TEXT NOT NULL, route_size INTEGER NOT NULL,
 route_blob_cid TEXT NOT NULL, route_record_cid TEXT NOT NULL,
 created_at TEXT NOT NULL,
 PRIMARY KEY(space,did,collection,rkey)
);
CREATE INDEX IF NOT EXISTS activities_timeline ON activities(started_at DESC,space,rkey);
CREATE TABLE IF NOT EXISTS cheers (
 space TEXT NOT NULL, did TEXT NOT NULL, collection TEXT NOT NULL,
 rkey TEXT NOT NULL, subject_space TEXT NOT NULL, subject_did TEXT NOT NULL,
 subject_collection TEXT NOT NULL, subject_rkey TEXT NOT NULL,
 created_at TEXT NOT NULL,
 PRIMARY KEY(space,did,collection,rkey)
);
CREATE INDEX IF NOT EXISTS cheers_subject ON cheers(subject_space,subject_did,subject_collection,subject_rkey);
CREATE TABLE IF NOT EXISTS author_state (
 did TEXT PRIMARY KEY, active INTEGER NOT NULL DEFAULT 1,
 deleted INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS checkpoint (
 id INTEGER PRIMARY KEY CHECK(id=1), source TEXT NOT NULL,
 cursor INTEGER NOT NULL DEFAULT 0, rebuild_at INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS route_geometry (
 blob_cid TEXT PRIMARY KEY, route_format TEXT NOT NULL,
 points TEXT NOT NULL, point_count INTEGER NOT NULL,
 min_lat REAL NOT NULL, min_lng REAL NOT NULL,
 max_lat REAL NOT NULL, max_lng REAL NOT NULL,
 cached_at TEXT NOT NULL
);`)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize demo database: %w", err)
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
	for _, setting := range []struct {
		key, value string
	}{
		{"pds_url", cfg.PDSURL},
		{"public_url", cfg.PublicURL},
		{"space_type", cfg.SpaceType},
		{"activity_collection", cfg.ActivityCollection},
		{"cheer_collection", cfg.CheerCollection},
	} {
		var saved string
		err := tx.QueryRowContext(ctx, "SELECT value FROM settings WHERE key=?", setting.key).Scan(&saved)
		if errors.Is(err, sql.ErrNoRows) {
			if _, err := tx.ExecContext(ctx, "INSERT INTO settings(key,value) VALUES(?,?)", setting.key, setting.value); err != nil {
				return err
			}
		} else if err != nil {
			return err
		} else if saved != setting.value {
			return fmt.Errorf("%s differs from the saved app configuration; use a separate data directory", setting.key)
		}
	}
	return tx.Commit()
}
