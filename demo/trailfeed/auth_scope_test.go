package main

import (
	"net/http"
	"strings"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/stretchr/testify/require"
)

func TestTrailfeedOAuthScopes(t *testing.T) {
	t.Parallel()

	cfg := Config{
		SpaceType:          "rehab.syndrome.trailfeed",
		ActivityCollection: "rehab.syndrome.trailactivity",
		CheerCollection:    "rehab.syndrome.trailcheer",
	}
	scopes := trailfeedOAuthScopes(cfg)
	require.Len(t, scopes, 4, "scopes = %d: %v", len(scopes), scopes)
	wantManage := "space:rehab.syndrome.trailfeed?authority=self&skey=self&collection=rehab.syndrome.trailactivity&collection=rehab.syndrome.trailcheer&action=read_self&action=create&action=delete&manage=create&manage=update"
	found := false
	for _, scope := range scopes {
		if scope == wantManage {
			found = true
		}
		require.False(t, strings.HasPrefix(scope, "rpc:"), "unexpected proxied RPC scope: %q", scope)
	}
	require.True(t, found, "missing space management scope in %v", scopes)
}

func TestSpaceCreateDetailScopeHint(t *testing.T) {
	t.Parallel()

	detail := spaceCreateDetail(&atclient.APIError{StatusCode: http.StatusForbidden, Name: "ScopeMissingError"})
	require.Contains(t, detail, "Sign out and sign in again", "detail = %q", detail)
}
