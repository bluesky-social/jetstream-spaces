package main

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	_ "modernc.org/sqlite"
)

func TestBlobWrongOwnerRejectedBeforeRemoteAccess(t *testing.T) {
	a := &App{cfg: Config{SpaceType: "app.example.scratchpad", Collection: "app.example.note"}}
	space := ManagedSpace{Space: "at://did:plc:owner/space/app.example.scratchpad/self", Owner: "did:plc:owner"}
	_, _, err := a.readNoteBlob(context.Background(), &Viewer{DID: "did:plc:other"}, space, Note{})
	if err == nil {
		t.Fatal("wrong owner accepted")
	}
}

func TestNoteBlobIntegritySizeAndUTF8(t *testing.T) {
	data := []byte("private note")
	c, err := (cid.Prefix{Version: 1, Codec: cid.Raw, MhType: multihash.SHA2_256, MhLength: 32}).Sum(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyNoteBytes(data, c, int64(len(data))); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		data []byte
		size int64
	}{
		{"digest", []byte("changed note"), int64(len(data))},
		{"short", data, int64(len(data) + 1)},
		{"excess", data, maxNoteBytes + 1},
		{"negative", data, -1},
		{"utf8", []byte{0xff}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if verifyNoteBytes(tc.data, c, tc.size) == nil {
				t.Fatal("invalid blob accepted")
			}
		})
	}
	wrong, err := (cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 32}).Sum(data)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawBlobCID(wrong.String()); err == nil {
		t.Fatal("non-raw blob accepted")
	}
}

func TestStaleGrantGenerationCannotReadOrDeleteReplacement(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	db.SetMaxOpenConns(1)
	store := &Store{DB: db}
	if err := initAuthStore(ctx, store); err != nil {
		t.Fatal(err)
	}
	old := Grant{DID: "did:plc:owner", SessionID: "session", GrantID: "old", Version: 1}
	_, err = db.ExecContext(ctx, `INSERT INTO oauth_grants(did,session_id,grant_id,version,scopes,data) VALUES(?,?,?,2,'[]','{}')`, old.DID, old.SessionID, "replacement")
	if err != nil {
		t.Fatal(err)
	}
	if current, err := store.GrantCurrent(ctx, old); err != nil || current {
		t.Fatalf("stale grant current=%v err=%v", current, err)
	}
	if _, err := store.GetSession(withGrant(ctx, old), "did:plc:owner", old.SessionID); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("stale read: %v", err)
	}
	if err := store.DeleteSession(withGrant(ctx, old), "did:plc:owner", old.SessionID); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("stale deletion: %v", err)
	}
	if current, err := store.CurrentGrant(ctx, old.DID); err != nil || current.GrantID != "replacement" {
		t.Fatalf("replacement lost: %+v %v", current, err)
	}
}
