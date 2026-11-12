package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/space-sync/appclient"
)

func TestCreateOwnSpaceUsesCurrentSpaceAPI(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	app.cfg.SpaceType = "com.example.trailfeed"
	app.cfg.ActivityCollection = "com.example.trailactivity"
	client, err := appclient.New(appclient.Config{
		SyncURL: "http://127.0.0.1:1", BrokerSecret: "test", Backend: trailSyncBackend{Store: app.store, app: app},
	})
	if err != nil {
		t.Fatal(err)
	}
	app.appClient = client
	owner := webOwnerDID
	space := "at://" + owner + "/space/com.example.trailfeed/self"
	var created, got, put bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/xrpc/com.atproto.space.createSpace":
			var input createSpaceInput
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				t.Error(err)
				return
			}
			if input.SpaceType != app.cfg.SpaceType || input.Skey != "self" ||
				input.Policy.Type != memberSpacePolicyType || input.Policy.PublicRead || input.Policy.PublicWrite ||
				len(input.Policy.AllowedApps) != 0 || input.Policy.PublishPolicy || input.Policy.PublishMembers {
				t.Errorf("unexpected create input: %+v", input)
			}
			created = true
			_ = json.NewEncoder(w).Encode(map[string]string{"uri": space})
		case "/xrpc/com.atproto.space.getSpace":
			got = true
			if r.URL.Query().Get("space") != space {
				t.Errorf("getSpace space = %q", r.URL.Query().Get("space"))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"uri": space, "policy": map[string]any{
				"$type": memberSpacePolicyType, "publicRead": false, "publicWrite": false,
				"publishPolicy": false, "publishMembers": false,
			}})
		case "/xrpc/com.atproto.memberspace.listMembers":
			if r.URL.Query().Get("space") != space {
				t.Errorf("listMembers space = %q", r.URL.Query().Get("space"))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"members": []any{}})
		case "/xrpc/com.atproto.memberspace.putMember":
			var input putMemberInput
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				t.Error(err)
				return
			}
			if input.Space != space || input.DID != owner || !input.Read || !input.Write {
				t.Errorf("unexpected putMember input: %+v", input)
			}
			put = true
			_ = json.NewEncoder(w).Encode(map[string]any{})
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	api := &atclient.APIClient{Host: server.URL, Client: server.Client()}
	if err := app.createOwnSpace(context.Background(), api, &Viewer{DID: owner, Handle: "alice.example"}); err != nil {
		t.Fatal(err)
	}
	if !created || !got || !put {
		t.Fatalf("create=%v get=%v put=%v", created, got, put)
	}
	saved, err := app.ownSpace(context.Background(), owner)
	if err != nil || saved.Space != space || saved.Handle != "alice.example" {
		t.Fatalf("saved space = %+v err=%v", saved, err)
	}
}

func TestCreateOwnSpaceRejectsPublicPolicy(t *testing.T) {
	t.Parallel()

	app := webTestApp(t)
	app.cfg.SpaceType = "com.example.trailfeed"
	app.cfg.ActivityCollection = "com.example.trailactivity"
	client, err := appclient.New(appclient.Config{
		SyncURL: "http://127.0.0.1:1", BrokerSecret: "test", Backend: trailSyncBackend{Store: app.store, app: app},
	})
	if err != nil {
		t.Fatal(err)
	}
	app.appClient = client
	space := "at://" + webOwnerDID + "/space/com.example.trailfeed/self"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/xrpc/com.atproto.space.createSpace":
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "SpaceAlreadyExists"})
		case "/xrpc/com.atproto.space.getSpace":
			_ = json.NewEncoder(w).Encode(map[string]any{"uri": space, "policy": map[string]any{
				"$type": memberSpacePolicyType, "publicRead": true, "publicWrite": false,
			}})
		default:
			t.Errorf("unexpected request after public policy: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	api := &atclient.APIClient{Host: server.URL, Client: server.Client()}
	if err := app.createOwnSpace(context.Background(), api, &Viewer{DID: webOwnerDID}); err == nil {
		t.Fatal("public policy was adopted")
	}
}
