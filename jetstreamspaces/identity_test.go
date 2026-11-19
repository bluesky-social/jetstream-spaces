package jetstreamspaces

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOldAuthorityDeletedResponseRechecksCurrentEndpoint(t *testing.T) {
	t.Parallel()

	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "board")
	did := syntax.DID("did:web:writer.example")
	signer, err := atcrypto.GeneratePrivateKeyP256()
	require.NoError(t, err)
	worker := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("authority inventory went to writer PDS") }))
	directory := worker.manager.opts.Directory.(*identity.MockDirectory)
	var currentCalls, oldCalls atomic.Int32
	current := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		currentCalls.Add(1)
		assert.False(t, r.URL.Path != "/xrpc/com.atproto.space.listWriters" || r.Header.Get("Atproto-Space-Audience") != ref.SpaceAuthority().String(), "current authority request lost protocol audience")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"repos": []any{}}))
	}))
	defer current.Close()
	setAuthority := func(host string) {
		directory.Insert(identity.Identity{DID: ref.SpaceAuthority(), Handle: syntax.HandleInvalid, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: host}}})
	}
	old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		oldCalls.Add(1)
		setAuthority(current.URL)
		w.WriteHeader(http.StatusBadRequest)
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"error": "SpaceDeleted", "message": "Old hosting endpoint no longer has this namespace"}))
	}))
	defer old.Close()
	setAuthority(old.URL)
	inventory, err := worker.inventory(context.Background())
	require.NoError(t, err)
	require.False(t, len(inventory) != 0 || oldCalls.Load() != 1 || currentCalls.Load() != 1 || worker.manager.deletedSpaces[ref], "old hosting signal was accepted as permanent authority deletion")
}
