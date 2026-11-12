package main

import (
	"net/http"
	"strings"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atclient"
)

func TestTrailfeedOAuthScopes(t *testing.T) {
	t.Parallel()

	cfg := Config{
		SpaceType:          "rehab.syndrome.trailfeed",
		ActivityCollection: "rehab.syndrome.trailactivity",
		CheerCollection:    "rehab.syndrome.trailcheer",
	}
	scopes := trailfeedOAuthScopes(cfg)
	if len(scopes) != 4 {
		t.Fatalf("scopes = %d: %v", len(scopes), scopes)
	}
	wantManage := "space:rehab.syndrome.trailfeed?authority=self&skey=self&collection=rehab.syndrome.trailactivity&collection=rehab.syndrome.trailcheer&action=read_self&action=create&action=delete&manage=create&manage=update"
	found := false
	for _, scope := range scopes {
		if scope == wantManage {
			found = true
		}
		if strings.HasPrefix(scope, "rpc:") {
			t.Fatalf("unexpected proxied RPC scope: %q", scope)
		}
	}
	if !found {
		t.Fatalf("missing space management scope in %v", scopes)
	}
}

func TestSpaceCreateDetailScopeHint(t *testing.T) {
	t.Parallel()

	detail := spaceCreateDetail(&atclient.APIError{StatusCode: http.StatusForbidden, Name: "ScopeMissingError"})
	if !strings.Contains(detail, "Sign out and sign in again") {
		t.Fatalf("detail = %q", detail)
	}
}
