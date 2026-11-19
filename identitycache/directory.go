package identitycache

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/util/ssrf"
	"github.com/earthboundkid/versioninfo/v2"
	"github.com/hashicorp/golang-lru/v2/expirable"
)

// Directory caches DID identities and handle mappings independently. Inner may be
// configured before the directory is used; it must not be changed concurrently
// with lookups.
type Directory struct {
	Inner identity.Directory

	errTTL           time.Duration
	invalidHandleTTL time.Duration
	handleCache      *expirable.LRU[syntax.Handle, handleEntry]
	identityCache    *expirable.LRU[syntax.DID, identityEntry]
	mu               sync.Mutex
	didLookups       map[syntax.DID]*cacheLookup[identityEntry]
	handleLookups    map[syntax.Handle]*cacheLookup[handleEntry]
}

type handleEntry struct {
	updated time.Time
	did     syntax.DID
	err     error
}

type identityEntry struct {
	updated  time.Time
	identity *identity.Identity
	err      error
}

type cacheLookup[T any] struct {
	// Publication flags are protected by Directory.mu. A handle purge can
	// suppress a DID lookup's optional prefill without discarding its identity.
	invalidated       bool
	skipHandlePrefill bool
	done              chan struct{}
	entry             T
}

var _ identity.Directory = (*Directory)(nil)

// NewCacheDirectory uses separate LRUs, each bounded by capacity. Zero capacity
// is unlimited. A zero hitTTL disables hit expiration; error and invalid-handle
// entries are additionally limited by errTTL and invalidHandleTTL respectively.
func NewCacheDirectory(inner identity.Directory, capacity int, hitTTL, errTTL, invalidHandleTTL time.Duration) *Directory {
	return &Directory{
		Inner:            inner,
		errTTL:           errTTL,
		invalidHandleTTL: invalidHandleTTL,
		handleCache:      expirable.NewLRU[syntax.Handle, handleEntry](capacity, nil, hitTTL),
		identityCache:    expirable.NewLRU[syntax.DID, identityEntry](capacity, nil, hitTTL),
		didLookups:       make(map[syntax.DID]*cacheLookup[identityEntry]),
		handleLookups:    make(map[syntax.Handle]*cacheLookup[handleEntry]),
	}
}

func (d *Directory) isHandleStale(e *handleEntry) bool {
	return e.err != nil && time.Since(e.updated) > d.errTTL
}

func (d *Directory) isIdentityStale(e *identityEntry) bool {
	if e.err != nil && time.Since(e.updated) > d.errTTL {
		return true
	}
	return e.identity != nil && e.identity.Handle.IsInvalidHandle() && time.Since(e.updated) > d.invalidHandleTTL
}

func (d *Directory) updateHandle(ctx context.Context, h syntax.Handle, pending *cacheLookup[handleEntry]) handleEntry {
	ident, err := d.Inner.LookupHandle(ctx, h)
	he := handleEntry{updated: time.Now(), err: err}
	if err != nil {
		// Cancellation belongs to this lookup, not to future cache callers.
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			d.mu.Lock()
			if !pending.invalidated {
				d.handleCache.Add(h, he)
			}
			d.mu.Unlock()
		}
		return he
	}

	he.did = ident.DID
	entry := identityEntry{updated: he.updated, identity: ident}
	d.mu.Lock()
	if !pending.invalidated {
		d.identityCache.Add(ident.DID, entry)
		d.handleCache.Add(ident.Handle.Normalize(), he)
	}
	d.mu.Unlock()
	return he
}

func lookupCached[K comparable, V any](
	ctx context.Context,
	d *Directory,
	key K,
	cache *expirable.LRU[K, V],
	stale func(*V) bool,
	lookups map[K]*cacheLookup[V],
	update func(context.Context, K, *cacheLookup[V]) V,
) (V, bool) {
	d.mu.Lock()
	if entry, ok := cache.Get(key); ok && !stale(&entry) {
		d.mu.Unlock()
		return entry, true
	}
	pending := lookups[key]
	coalesced := pending != nil
	if !coalesced {
		pending = &cacheLookup[V]{done: make(chan struct{})}
		lookups[key] = pending
	}
	d.mu.Unlock()

	if coalesced {
		select {
		case <-pending.done:
			return pending.entry, true
		case <-ctx.Done():
			var zero V
			return zero, false
		}
	}

	entry := update(ctx, key, pending)
	d.mu.Lock()
	pending.entry = entry
	if lookups[key] == pending {
		delete(lookups, key)
	}
	close(pending.done)
	d.mu.Unlock()
	return entry, true
}

// ResolveHandle resolves a normalized handle, using the same verified identity
// lookup as LookupHandle when its mapping is not already cached.
func (d *Directory) ResolveHandle(ctx context.Context, h syntax.Handle) (syntax.DID, error) {
	h = h.Normalize()
	if h.IsInvalidHandle() {
		return "", fmt.Errorf("can not resolve handle: %w", identity.ErrInvalidHandle)
	}
	entry, ok := lookupCached(ctx, d, h, d.handleCache, d.isHandleStale, d.handleLookups, d.updateHandle)
	if !ok {
		return "", ctx.Err()
	}
	return entry.did, entry.err
}

func (d *Directory) updateDID(ctx context.Context, did syntax.DID, pending *cacheLookup[identityEntry]) identityEntry {
	ident, err := d.Inner.LookupDID(ctx, did)
	entry := identityEntry{updated: time.Now(), identity: ident, err: err}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return entry
	}

	d.mu.Lock()
	if !pending.invalidated {
		d.identityCache.Add(did, entry)
		if !pending.skipHandlePrefill && err == nil && !ident.Handle.IsInvalidHandle() {
			d.handleCache.Add(ident.Handle.Normalize(), handleEntry{updated: entry.updated, did: did})
		}
	}
	d.mu.Unlock()
	return entry
}

func (d *Directory) LookupDID(ctx context.Context, did syntax.DID) (*identity.Identity, error) {
	entry, ok := lookupCached(ctx, d, did, d.identityCache, d.isIdentityStale, d.didLookups, d.updateDID)
	if !ok {
		return nil, ctx.Err()
	}
	return entry.identity, entry.err
}

func (d *Directory) LookupHandle(ctx context.Context, h syntax.Handle) (*identity.Identity, error) {
	h = h.Normalize()
	did, err := d.ResolveHandle(ctx, h)
	if err != nil {
		return nil, err
	}
	ident, err := d.LookupDID(ctx, did)
	if err != nil {
		return nil, err
	}
	declared, err := ident.DeclaredHandle()
	if err != nil {
		return nil, fmt.Errorf("could not verify handle/DID mapping: %w", err)
	}
	if declared != h {
		return nil, fmt.Errorf("%w: %s != %s", identity.ErrHandleMismatch, declared, h)
	}
	return ident, nil
}

func (d *Directory) Lookup(ctx context.Context, atid syntax.AtIdentifier) (*identity.Identity, error) {
	if handle, err := atid.AsHandle(); err == nil {
		return d.LookupHandle(ctx, handle)
	}
	if did, err := atid.AsDID(); err == nil {
		return d.LookupDID(ctx, did)
	}
	return nil, fmt.Errorf("at-identifier neither a Handle nor a DID")
}

// Purge removes only the indicated resident entry and fences pending work that
// could republish it. Unresolved handles cannot yet be matched to a purged DID,
// so a DID purge fences all pending handle work. A handle purge suppresses pending
// DID lookups' optional handle prefills, but retains their identity publications.
// Existing callers still receive their original pending result directly.
func (d *Directory) Purge(ctx context.Context, atid syntax.AtIdentifier) error {
	if handle, err := atid.AsHandle(); err == nil {
		handle = handle.Normalize()
		d.mu.Lock()
		d.handleCache.Remove(handle)
		if pending := d.handleLookups[handle]; pending != nil {
			pending.invalidated = true
			delete(d.handleLookups, handle)
		}
		for _, pending := range d.didLookups {
			pending.skipHandlePrefill = true
		}
		d.mu.Unlock()
		return nil
	}
	if did, err := atid.AsDID(); err == nil {
		d.mu.Lock()
		d.identityCache.Remove(did)
		if pending := d.didLookups[did]; pending != nil {
			pending.invalidated = true
			delete(d.didLookups, did)
		}
		for _, pending := range d.handleLookups {
			pending.invalidated = true
		}
		clear(d.handleLookups)
		d.mu.Unlock()
		return nil
	}
	return fmt.Errorf("at-identifier neither a Handle nor a DID")
}

// NewDefaultDirectory uses Indigo's default identity resolution with a purge-fenced
// cache. It rejects environment proxies and redirects. Zero capacity is unlimited.
func NewDefaultDirectory(capacity int) *Directory {
	ssrfHTTPDialer := ssrf.PublicOnlyDialer()
	transport := &http.Transport{
		DialContext:           ssrfHTTPDialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	base := &identity.BaseDirectory{
		PLCURL: identity.DefaultPLCURL,
		HTTPClient: http.Client{
			Timeout:   10 * time.Second,
			Transport: transport,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return errors.New("identity redirects are not allowed")
			},
		},
		Resolver: net.Resolver{
			Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
				d := net.Dialer{Timeout: 3 * time.Second}
				return d.DialContext(ctx, network, address)
			},
		},
		// Indigo's authoritative fallback dials advertised nameservers directly.
		// Keep DNS on the configured resolver and use HTTPS as the fallback.
		TryAuthoritativeDNS:   false,
		SkipDNSDomainSuffixes: []string{".bsky.social"},
		UserAgent:             "indigo-identity/" + versioninfo.Short(),
	}
	base.PLCClient = &base.HTTPClient
	return NewCacheDirectory(base, capacity, 24*time.Hour, 2*time.Minute, 5*time.Minute)
}

// SetHTTPClient configures the HTTP and PLC client on the underlying BaseDirectory.
func (d *Directory) SetHTTPClient(client *http.Client) {
	if base, ok := d.Inner.(*identity.BaseDirectory); ok && client != nil {
		base.HTTPClient = *client
		base.PLCClient = client
	}
}

// SetPLCURL configures the PLC directory root URL on the underlying BaseDirectory.
func (d *Directory) SetPLCURL(plcURL string) {
	if base, ok := d.Inner.(*identity.BaseDirectory); ok {
		base.PLCURL = plcURL
	}
}
