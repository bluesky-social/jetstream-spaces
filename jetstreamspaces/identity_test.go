package jetstreamspaces

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/identitycache"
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

// The first lookup captures a document before migration, then remains in flight
// while a deletion decision purges the cache and resolves current authority.
type heldIdentityDirectory struct {
	identity.Directory
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (d *heldIdentityDirectory) hold(ctx context.Context, ident *identity.Identity, err error) (*identity.Identity, error) {
	held := false
	d.once.Do(func() {
		held = true
		close(d.started)
	})
	if held {
		select {
		case <-d.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return ident, err
}

func (d *heldIdentityDirectory) LookupDID(ctx context.Context, did syntax.DID) (*identity.Identity, error) {
	ident, err := d.Directory.LookupDID(ctx, did)
	return d.hold(ctx, ident, err)
}

func (d *heldIdentityDirectory) LookupHandle(ctx context.Context, handle syntax.Handle) (*identity.Identity, error) {
	ident, err := d.Directory.LookupHandle(ctx, handle)
	return d.hold(ctx, ident, err)
}

func TestAccountMigrationFencesPrePurgeIdentityLookups(t *testing.T) {
	t.Parallel()

	for _, lookup := range []string{"did", "handle"} {
		t.Run(lookup, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			did := syntax.DID("did:web:writer.example")
			handle := syntax.Handle("writer.example")
			var oldCalls, currentCalls atomic.Int32
			old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				oldCalls.Add(1)
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": false, "status": "deleted"}))
			}))
			defer old.Close()
			current := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				currentCalls.Add(1)
				assert.False(t, r.URL.Path != "/xrpc/com.atproto.sync.getRepoStatus" || r.URL.Query().Get("did") != did.String(), "migration check lost current account identity")
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": true}))
			}))
			defer current.Close()
			inner := identity.NewMockDirectory()
			setHost := func(host string) {
				inner.Insert(identity.Identity{DID: did, Handle: handle, AlsoKnownAs: []string{"at://" + handle.String()}, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: host}}})
			}
			setHost(old.URL)
			held := &heldIdentityDirectory{Directory: inner, started: make(chan struct{}), release: make(chan struct{})}
			var release sync.Once
			unblock := func() { release.Do(func() { close(held.release) }) }
			defer unblock()
			cache := identitycache.NewCacheDirectory(held, 32, time.Hour, time.Minute, time.Minute)
			oldDone := make(chan error, 1)
			go func() {
				var err error
				if lookup == "handle" {
					_, err = cache.ResolveHandle(ctx, handle)
				} else {
					_, err = cache.LookupDID(ctx, did)
				}
				oldDone <- err
			}()
			select {
			case <-held.started:
			case <-ctx.Done():
				t.Fatal("old document lookup never started")
			}
			setHost(current.URL)
			manager := &Manager{opts: Options{PublicOrigin: "https://app.example", Directory: cache, AllowLoopback: true}}
			confirmed, err := manager.confirmAccountDeletion(ctx, did)
			if err != nil || confirmed || oldCalls.Load() != 0 || currentCalls.Load() != 1 {
				t.Fatalf("pre-purge lookup supplied migrated deletion authority: confirmed=%v old=%d current=%d err=%v", confirmed, oldCalls.Load(), currentCalls.Load(), err)
			}
			unblock()
			require.NoError(t, <-oldDone)
			ident, err := cache.LookupDID(ctx, did)
			require.False(t, err != nil || ident.PDSEndpoint() != current.URL, "pre-purge %s work reinserted stale PDS authority: %v", lookup, err)
		})
	}
}

func TestOldAuthorityRetryFencesPrePurgeLookup(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "board")
	did := syntax.DID("did:web:writer.example")
	signer, err := atcrypto.GeneratePrivateKeyP256()
	require.NoError(t, err)
	worker := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("authority lookup reached writer PDS") }))
	inner := worker.manager.opts.Directory.(*identity.MockDirectory)
	var oldCalls, currentCalls atomic.Int32
	current := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		currentCalls.Add(1)
		assert.False(t, r.URL.Path != "/xrpc/com.atproto.space.listWriters" || r.Header.Get("Atproto-Space-Audience") != ref.SpaceAuthority().String(), "current authority retry lost original space audience")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"repos": []any{}}))
	}))
	defer current.Close()
	setAuthority := func(host string) {
		inner.Insert(identity.Identity{DID: ref.SpaceAuthority(), Handle: syntax.HandleInvalid, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: host}}})
	}
	held := &heldIdentityDirectory{Directory: inner, started: make(chan struct{}), release: make(chan struct{})}
	var release sync.Once
	unblock := func() { release.Do(func() { close(held.release) }) }
	defer unblock()
	cache := identitycache.NewCacheDirectory(inner, 32, time.Hour, time.Minute, time.Minute)
	oldDone := make(chan error, 1)
	old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if oldCalls.Add(1) == 1 {
			atid, err := syntax.ParseAtIdentifier(ref.SpaceAuthority().String())
			if err != nil {
				t.Error(err)
				return
			}
			if err := cache.Purge(ctx, atid); err != nil {
				t.Error(err)
				return
			}
			go func() {
				_, err := cache.LookupDID(ctx, ref.SpaceAuthority())
				oldDone <- err
			}()
			select {
			case <-held.started:
			case <-ctx.Done():
				t.Error("old authority document lookup never started")
				return
			}
			setAuthority(current.URL)
		}
		w.WriteHeader(http.StatusBadRequest)
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"error": "SpaceDeleted", "message": "Obsolete authority host"}))
	}))
	defer old.Close()
	setAuthority(old.URL)
	if _, err := cache.LookupDID(ctx, ref.SpaceAuthority()); err != nil {
		t.Fatal(err)
	}
	cache.Inner = held
	worker.manager.opts.Directory = cache
	worker.manager.opts.Client = spaces.NewClient(spaces.ClientOptions{Directory: cache, HTTPClient: DefaultHTTPClient(true)})
	credential, err := spaces.NewCredential("fixture-credential", signer)
	require.NoError(t, err)
	worker.registered.space = worker.manager.opts.Client.Space(ref, credential)
	inventory, err := worker.inventory(ctx)
	if err != nil || len(inventory) != 0 || oldCalls.Load() != 1 || currentCalls.Load() != 1 || worker.manager.deletedSpaces[ref] {
		t.Fatalf("old authority in-flight lookup defeated deletion retry: old=%d current=%d err=%v", oldCalls.Load(), currentCalls.Load(), err)
	}
	unblock()
	require.NoError(t, <-oldDone)
	ident, err := cache.LookupDID(ctx, ref.SpaceAuthority())
	require.False(t, err != nil || ident.Services["atproto_pds"].URL != current.URL, "obsolete authority lookup repopulated cache: %v", err)
}
