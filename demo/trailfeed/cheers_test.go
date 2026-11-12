package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestCheerRKeyIsStableAndValid(t *testing.T) {
	t.Parallel()

	subject := "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.trailfeed/self/did:plc:bbbbbbbbbbbbbbbbbbbbbbbb/com.example.trailactivity/3abc"
	first := cheerRKey(subject)
	if len(first) != 32 || strings.Trim(first, "0123456789abcdef") != "" {
		t.Fatalf("rkey = %q", first)
	}
	if second := cheerRKey(subject); second != first {
		t.Fatalf("rkey changed: %q != %q", first, second)
	}
	if other := cheerRKey(subject + "x"); other == first {
		t.Fatal("different subjects produced the same cheer rkey")
	}
}

func TestCreateAndDeleteCheerUseOwnSpace(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	viewer := &Viewer{DID: webReaderDID}
	own := ManagedSpace{Space: "at://" + webReaderDID + "/space/com.example.trailfeed/self", Owner: webReaderDID}
	subject := webSpaceRef + "/" + webOwnerDID + "/" + app.cfg.ActivityCollection + "/3abc"
	var created, deleted bool
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/xrpc/com.atproto.space.createRecord":
			var input createActivityInput
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				t.Error(err)
				return
			}
			var record map[string]any
			if err := json.Unmarshal(input.Record, &record); err != nil {
				t.Error(err)
				return
			}
			if input.Space != own.Space || input.Repo != viewer.DID || input.Collection != app.cfg.CheerCollection ||
				input.Rkey != cheerRKey(subject) || record["$type"] != app.cfg.CheerCollection ||
				record["subject"] != subject || record["createdAt"] == "" {
				t.Errorf("unexpected cheer input: %+v record=%+v", input, record)
			}
			created = true
			_ = json.NewEncoder(w).Encode(map[string]string{
				"uri": own.Space + "/" + viewer.DID + "/" + app.cfg.CheerCollection + "/" + input.Rkey,
				"cid": "cid",
			})
		case "/xrpc/com.atproto.space.deleteRecord":
			var input struct {
				Space, Repo, Collection, Rkey string
			}
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				t.Error(err)
				return
			}
			if input.Space != own.Space || input.Repo != viewer.DID || input.Collection != app.cfg.CheerCollection ||
				input.Rkey != cheerRKey(subject) {
				t.Errorf("unexpected delete input: %+v", input)
			}
			deleted = true
			_ = json.NewEncoder(w).Encode(map[string]any{})
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	})
	if err := app.createCheer(context.Background(), api, viewer, own, subject); err != nil {
		t.Fatal(err)
	}
	if !created {
		t.Fatal("cheer was not created")
	}
	if err := app.deleteCheer(context.Background(), api, viewer, own, subject); err != nil {
		t.Fatal(err)
	}
	if !deleted {
		t.Fatal("cheer was not deleted")
	}
}

func TestCreateCheerWritesOnlyTheSpaceRecord(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	viewer := &Viewer{DID: webReaderDID}
	own := ManagedSpace{Space: "at://" + webReaderDID + "/space/com.example.trailfeed/self", Owner: webReaderDID}
	subject := webSpaceRef + "/" + webOwnerDID + "/" + app.cfg.ActivityCollection + "/3abc"
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.space.createRecord" {
			t.Errorf("unexpected request: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		var input createActivityInput
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{
			"uri": own.Space + "/" + viewer.DID + "/" + app.cfg.CheerCollection + "/" + input.Rkey,
			"cid": "cid",
		})
	})
	if err := app.createCheer(context.Background(), api, viewer, own, subject); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := app.store.DB.QueryRow(`SELECT COUNT(*) FROM cheers`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("cheer handler wrote the local projection: count=%d err=%v", count, err)
	}
}

func TestCreateCheerTreatsExistingRecordAsCheered(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	viewer := &Viewer{DID: webReaderDID}
	own := ManagedSpace{Space: "at://" + webReaderDID + "/space/com.example.trailfeed/self", Owner: webReaderDID}
	subject := webSpaceRef + "/" + webOwnerDID + "/" + app.cfg.ActivityCollection + "/3abc"
	api := webNativeClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.space.createRecord" {
			t.Errorf("unexpected request: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "RecordAlreadyExists", "message": "already exists"})
	})
	if err := app.createCheer(context.Background(), api, viewer, own, subject); err != nil {
		t.Fatal(err)
	}
}
