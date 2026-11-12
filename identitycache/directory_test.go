package identitycache

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

func TestDefaultDirectoryRejectsLoopbackPLC(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	directory := NewDefaultDirectory(1)
	directory.Inner.(*identity.BaseDirectory).PLCURL = server.URL
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := directory.LookupDID(ctx, syntax.DID("did:plc:abcdefghijklmnopqrstuvwx"))
	if !errors.Is(err, identity.ErrDIDResolutionFailed) || hits.Load() != 0 {
		t.Fatalf("default PLC policy: resolution failure=%t destination hits=%d", errors.Is(err, identity.ErrDIDResolutionFailed), hits.Load())
	}
}

//nolint:paralleltest // Only the subprocess launcher is parallel; the child changes environment.
func TestDefaultDirectoryRejectsProxyAndRedirect(t *testing.T) {
	const helper = "SPACE_SYNC_IDENTITYCACHE_POLICY_TEST"
	if os.Getenv(helper) != "1" {
		t.Parallel()

		command := exec.Command(os.Args[0], "-test.run=^TestDefaultDirectoryRejectsProxyAndRedirect$")
		command.Env = append(os.Environ(), helper+"=1")
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("isolated factory policy check failed: %v\n%s", err, output)
		}
		return
	}
	var proxyHits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxy.Close()
	for _, name := range []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"} {
		t.Setenv(name, proxy.URL)
	}
	for _, name := range []string{"NO_PROXY", "no_proxy", "REQUEST_METHOD"} {
		t.Setenv(name, "")
	}
	for _, redirect := range []bool{false, true} {
		name := "direct"
		if redirect {
			name = "redirect"
		}
		t.Run(name, func(t *testing.T) {
			var originHits, targetHits atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				targetHits.Add(1)
				w.WriteHeader(http.StatusNotFound)
			}))
			defer target.Close()
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				originHits.Add(1)
				if redirect {
					http.Redirect(w, r, target.URL, http.StatusFound)
					return
				}
				_, _ = w.Write([]byte(`{"id":"did:plc:abcdefghijklmnopqrstuvwx"}`))
			}))
			defer origin.Close()
			directory := NewDefaultDirectory(1)
			base := directory.Inner.(*identity.BaseDirectory)
			base.PLCURL = "http://192.0.2.12"
			transport := base.HTTPClient.Transport.(*http.Transport)
			// Map only the origin's documentation address to the fixture. Leave
			// the actual client proxy and redirect policies in place.
			transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				if address == "192.0.2.12:80" {
					address = origin.Listener.Addr().String()
				}
				return (&net.Dialer{}).DialContext(ctx, network, address)
			}
			defer transport.CloseIdleConnections()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := directory.LookupDID(ctx, syntax.DID("did:plc:abcdefghijklmnopqrstuvwx"))
			if (!redirect && err != nil) || (redirect && !errors.Is(err, identity.ErrDIDResolutionFailed)) || originHits.Load() != 1 || targetHits.Load() != 0 || proxyHits.Load() != 0 {
				t.Fatalf("factory policy: redirect=%t failed=%t origin=%d target=%d proxy=%d", redirect, err != nil, originHits.Load(), targetHits.Load(), proxyHits.Load())
			}
		})
	}
}

func TestDefaultDirectoryDoesNotDialAdvertisedNameservers(t *testing.T) {
	t.Parallel()

	dns, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var txtQueries, nsQueries, httpAttempts atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		packet := make([]byte, 4096)
		for {
			n, address, err := dns.ReadFrom(packet)
			if err != nil {
				return
			}
			if n < 12 {
				continue
			}
			position := 12
			for position < n && packet[position] != 0 {
				position += int(packet[position]) + 1
			}
			if position+5 > n {
				continue
			}
			switch binary.BigEndian.Uint16(packet[position+1 : position+3]) {
			case 16:
				txtQueries.Add(1)
			case 2:
				nsQueries.Add(1)
			}
			response := append([]byte(nil), packet[:n]...)
			response[2], response[3] = 0x81, 0x83 // Recursive NXDOMAIN response.
			_, _ = dns.WriteTo(response, address)
		}
	}()
	defer func() {
		_ = dns.Close()
		<-done
	}()
	directory := NewDefaultDirectory(1)
	base := directory.Inner.(*identity.BaseDirectory)
	base.Resolver = net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "udp", dns.LocalAddr().String())
	}}
	base.HTTPClient.Transport = &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		httpAttempts.Add(1)
		return nil, errors.New("HTTPS fixture unavailable")
	}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err = directory.LookupHandle(ctx, syntax.Handle("writer.example.com"))
	if err == nil || txtQueries.Load() == 0 || nsQueries.Load() != 0 || httpAttempts.Load() == 0 {
		t.Fatalf("handle policy: failed=%t TXT=%d NS=%d HTTPS=%d", err != nil, txtQueries.Load(), nsQueries.Load(), httpAttempts.Load())
	}
}

type directoryFuncs struct {
	identity.Directory
	did    func(context.Context, syntax.DID) (*identity.Identity, error)
	handle func(context.Context, syntax.Handle) (*identity.Identity, error)
}

func (d *directoryFuncs) LookupDID(ctx context.Context, did syntax.DID) (*identity.Identity, error) {
	return d.did(ctx, did)
}

func (d *directoryFuncs) LookupHandle(ctx context.Context, handle syntax.Handle) (*identity.Identity, error) {
	return d.handle(ctx, handle)
}

func testIdentity(name string) *identity.Identity {
	return &identity.Identity{
		DID:         syntax.DID("did:web:" + name + ".example"),
		Handle:      syntax.Handle(name + ".example"),
		AlsoKnownAs: []string{"at://" + name + ".example"},
	}
}

func TestIndependentBoundedLRUs(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	a, b, c := testIdentity("a"), testIdentity("b"), testIdentity("c")
	identities := map[syntax.DID]*identity.Identity{a.DID: a, b.DID: b, c.DID: c}
	didCalls := make(map[syntax.DID]int)
	handleCalls := make(map[syntax.Handle]int)
	inner := &directoryFuncs{
		did: func(_ context.Context, did syntax.DID) (*identity.Identity, error) {
			didCalls[did]++
			return identities[did], nil
		},
		handle: func(_ context.Context, h syntax.Handle) (*identity.Identity, error) {
			handleCalls[h]++
			return b, nil
		},
	}
	cache := NewCacheDirectory(inner, 2, 0, time.Minute, time.Minute)
	lookup := func(ident *identity.Identity) {
		t.Helper()
		got, err := cache.LookupDID(ctx, ident.DID)
		if err != nil || got != ident {
			t.Fatalf("LookupDID(%s) = %p, %v; want original identity %p", ident.DID, got, err, ident)
		}
	}
	resolve := func(ident *identity.Identity) {
		t.Helper()
		got, err := cache.ResolveHandle(ctx, ident.Handle)
		if err != nil || got != ident.DID {
			t.Fatalf("ResolveHandle(%s) = %s, %v", ident.Handle, got, err)
		}
	}
	lookup(a)
	lookup(b)
	resolve(a) // Make A newest only in the handle LRU.
	lookup(b)  // Make B newest only in the DID LRU.
	lookup(c)  // Evict identity A and handle B independently.
	resolve(a)
	lookup(b)
	if didCalls[b.DID] != 1 || handleCalls[a.Handle] != 0 {
		t.Fatal("independent LRU accesses evicted the wrong resident entry")
	}
	resolve(b)
	lookup(a)
	if handleCalls[b.Handle] != 1 || didCalls[a.DID] != 2 {
		t.Fatalf("bounded LRUs did not evict their oldest entries: DID calls=%v handle calls=%v", didCalls, handleCalls)
	}
}

func TestCapacityZeroIsUnlimited(t *testing.T) {
	t.Parallel()

	var calls int
	inner := &directoryFuncs{did: func(_ context.Context, did syntax.DID) (*identity.Identity, error) {
		calls++
		return &identity.Identity{DID: did, Handle: syntax.HandleInvalid}, nil
	}}
	cache := NewCacheDirectory(inner, 0, 0, time.Hour, time.Hour)
	for range 2 {
		for _, name := range []string{"a", "b", "c"} {
			if _, err := cache.LookupDID(t.Context(), testIdentity(name).DID); err != nil {
				t.Fatal(err)
			}
		}
	}
	if calls != 3 {
		t.Fatalf("zero capacity evicted entries: %d inner lookups, want 3", calls)
	}
}

func TestPurgeKeepsOtherResidentEntries(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"did", "handle"} {
		t.Run(kind, func(t *testing.T) {
			a, b := testIdentity("a"), testIdentity("b")
			didCalls, handleCalls := 0, 0
			inner := &directoryFuncs{
				did: func(_ context.Context, did syntax.DID) (*identity.Identity, error) {
					didCalls++
					if did == a.DID {
						return a, nil
					}
					return b, nil
				},
				handle: func(_ context.Context, h syntax.Handle) (*identity.Identity, error) {
					handleCalls++
					if h != a.Handle {
						t.Errorf("inner received unnormalized or unrelated handle %q", h)
					}
					return a, nil
				},
			}
			cache := NewCacheDirectory(inner, 2, 0, time.Minute, time.Minute)
			for _, ident := range []*identity.Identity{a, b} {
				if _, err := cache.LookupDID(t.Context(), ident.DID); err != nil {
					t.Fatal(err)
				}
			}
			identifier := a.DID.String()
			if kind == "handle" {
				identifier = "A.ExAmPlE"
			}
			atid, err := syntax.ParseAtIdentifier(identifier)
			if err != nil {
				t.Fatal(err)
			}
			if err := cache.Purge(t.Context(), atid); err != nil {
				t.Fatal(err)
			}
			for _, ident := range []*identity.Identity{b, a} {
				if got, err := cache.ResolveHandle(t.Context(), ident.Handle); err != nil || got != ident.DID {
					t.Fatalf("resident mapping lost: %s, %v", got, err)
				}
				if got, err := cache.LookupDID(t.Context(), ident.DID); err != nil || got != ident {
					t.Fatalf("resident identity lost: %p, %v", got, err)
				}
			}
			wantDID, wantHandle := 3, 0
			if kind == "handle" {
				wantDID, wantHandle = 2, 1
			}
			if didCalls != wantDID || handleCalls != wantHandle {
				t.Fatalf("purge removed more than its resident entry: DID calls=%d, handle calls=%d", didCalls, handleCalls)
			}
		})
	}
}

func TestShortLivedIdentityEntries(t *testing.T) {
	t.Parallel()

	cachedErr := errors.New("cached resolution failure")
	for _, kind := range []string{"valid", "invalid handle", "error"} {
		for _, stale := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stale=%t", kind, stale), func(t *testing.T) {
				cached, fresh := testIdentity("cached"), testIdentity("fresh")
				fresh.DID = cached.DID
				entry := identityEntry{updated: time.Now(), identity: cached}
				if stale {
					entry.updated = entry.updated.Add(-time.Hour)
				}
				switch kind {
				case "invalid handle":
					cached.Handle = syntax.HandleInvalid
				case "error":
					entry.identity, entry.err = nil, cachedErr
				}
				calls := 0
				inner := &directoryFuncs{did: func(context.Context, syntax.DID) (*identity.Identity, error) {
					calls++
					return fresh, nil
				}}
				cache := NewCacheDirectory(inner, 1, 0, time.Minute, time.Minute)
				cache.identityCache.Add(cached.DID, entry)
				got, err := cache.LookupDID(t.Context(), cached.DID)
				if stale && kind != "valid" {
					if err != nil || got != fresh || calls != 1 {
						t.Fatalf("expired short-lived entry was reused: %p, %v; calls=%d", got, err, calls)
					}
				} else if got != entry.identity || err != entry.err || calls != 0 {
					t.Fatalf("live entry was not reused: %p, %v; calls=%d", got, err, calls)
				}
			})
		}
	}
}

func TestHandleErrorTTL(t *testing.T) {
	t.Parallel()

	for _, stale := range []bool{false, true} {
		t.Run(fmt.Sprintf("stale=%t", stale), func(t *testing.T) {
			ident := testIdentity("a")
			entry := handleEntry{updated: time.Now(), err: identity.ErrHandleNotFound}
			if stale {
				entry.updated = entry.updated.Add(-time.Hour)
			}
			calls := 0
			inner := &directoryFuncs{handle: func(context.Context, syntax.Handle) (*identity.Identity, error) {
				calls++
				return ident, nil
			}}
			cache := NewCacheDirectory(inner, 1, 0, time.Minute, time.Minute)
			cache.handleCache.Add(ident.Handle, entry)
			did, err := cache.ResolveHandle(t.Context(), ident.Handle)
			if stale {
				if err != nil || did != ident.DID || calls != 1 {
					t.Fatalf("expired handle error was reused: %s, %v; calls=%d", did, err, calls)
				}
			} else if !errors.Is(err, identity.ErrHandleNotFound) || calls != 0 {
				t.Fatalf("live handle error was not reused: %s, %v; calls=%d", did, err, calls)
			}
		})
	}
}

func TestLookupHandleRechecksCachedMapping(t *testing.T) {
	t.Parallel()

	for _, declaration := range []string{"other.example", ""} {
		t.Run(declaration, func(t *testing.T) {
			original := testIdentity("a")
			current := original
			inner := &directoryFuncs{
				handle: func(_ context.Context, h syntax.Handle) (*identity.Identity, error) {
					if h != original.Handle {
						t.Errorf("unnormalized lookup handle: %q", h)
					}
					return original, nil
				},
				did: func(context.Context, syntax.DID) (*identity.Identity, error) {
					return current, nil
				},
			}
			cache := NewCacheDirectory(inner, 1, 0, time.Minute, time.Minute)
			if got, err := cache.LookupHandle(t.Context(), syntax.Handle("A.ExAmPlE")); err != nil || got != original {
				t.Fatalf("normalized lookup failed: %p, %v", got, err)
			}
			current = &identity.Identity{DID: original.DID, Handle: syntax.HandleInvalid}
			wantErr := identity.ErrHandleNotDeclared
			if declaration != "" {
				current.AlsoKnownAs = []string{"at://" + declaration}
				wantErr = identity.ErrHandleMismatch
			}
			atid, err := syntax.ParseAtIdentifier(original.DID.String())
			if err != nil {
				t.Fatal(err)
			}
			if err := cache.Purge(t.Context(), atid); err != nil {
				t.Fatal(err)
			}
			if got, err := cache.LookupHandle(t.Context(), original.Handle); got != nil || !errors.Is(err, wantErr) {
				t.Fatalf("cached mapping bypassed current DID declaration: %p, %v; want %v", got, err, wantErr)
			}
		})
	}
}

// Done is evaluated by the coalesced wait select, so observing it synchronizes
// tests with a waiter that has already joined the pending lookup.
type observedContext struct {
	context.Context
	observed chan struct{}
	once     sync.Once
}

func (c *observedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

func cacheLookupFunc(cache *Directory, kind string, ident *identity.Identity) func(context.Context) error {
	if kind == "handle" {
		return func(ctx context.Context) error {
			_, err := cache.ResolveHandle(ctx, ident.Handle)
			return err
		}
	}
	return func(ctx context.Context) error {
		_, err := cache.LookupDID(ctx, ident.DID)
		return err
	}
}

func awaitSignal(t *testing.T, ctx context.Context, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatal("timed out waiting for lookup synchronization")
	}
}

func awaitError(t *testing.T, ctx context.Context, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		t.Fatal("timed out waiting for lookup result")
		return nil
	}
}

func TestCoalescedWaiterCanCancel(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"did", "handle"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ident := testIdentity("a")
			started, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			resolve := func(ctx context.Context) (*identity.Identity, error) {
				calls.Add(1)
				close(started)
				select {
				case <-release:
					return ident, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			inner := &directoryFuncs{
				did:    func(ctx context.Context, _ syntax.DID) (*identity.Identity, error) { return resolve(ctx) },
				handle: func(ctx context.Context, _ syntax.Handle) (*identity.Identity, error) { return resolve(ctx) },
			}
			cache := NewCacheDirectory(inner, 1, 0, time.Minute, time.Minute)
			lookup := cacheLookupFunc(cache, kind, ident)
			leader := make(chan error, 1)
			go func() { leader <- lookup(ctx) }()
			awaitSignal(t, ctx, started)
			waitCtx, cancelWaiter := context.WithCancel(ctx)
			defer cancelWaiter()
			waiterCtx := &observedContext{Context: waitCtx, observed: make(chan struct{})}
			waiter := make(chan error, 1)
			go func() { waiter <- lookup(waiterCtx) }()
			awaitSignal(t, ctx, waiterCtx.observed)
			cancelWaiter()
			if err := awaitError(t, ctx, waiter); !errors.Is(err, context.Canceled) {
				t.Fatalf("waiter cancellation = %v", err)
			}
			close(release)
			if err := awaitError(t, ctx, leader); err != nil {
				t.Fatalf("waiter canceled leader: %v", err)
			}
			if err := lookup(ctx); err != nil || calls.Load() != 1 {
				t.Fatalf("leader result was not cached: %v; calls=%d", err, calls.Load())
			}
		})
	}
}

func TestCoalescedUncacheableErrorsDeliveredDirectly(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"did", "handle"} {
		for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
			t.Run(kind+"/"+cause.Error(), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				ident := testIdentity("a")
				started, release := make(chan struct{}), make(chan struct{})
				firstErr := fmt.Errorf("inner lookup: %w", cause)
				var calls atomic.Int32
				resolve := func(ctx context.Context) (*identity.Identity, error) {
					if calls.Add(1) != 1 {
						return ident, nil
					}
					close(started)
					select {
					case <-release:
						return nil, firstErr
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				inner := &directoryFuncs{
					did:    func(ctx context.Context, _ syntax.DID) (*identity.Identity, error) { return resolve(ctx) },
					handle: func(ctx context.Context, _ syntax.Handle) (*identity.Identity, error) { return resolve(ctx) },
				}
				cache := NewCacheDirectory(inner, 1, 0, time.Minute, time.Minute)
				lookup := cacheLookupFunc(cache, kind, ident)
				leader, waiter := make(chan error, 1), make(chan error, 1)
				go func() { leader <- lookup(ctx) }()
				awaitSignal(t, ctx, started)
				waiterCtx := &observedContext{Context: ctx, observed: make(chan struct{})}
				go func() { waiter <- lookup(waiterCtx) }()
				awaitSignal(t, ctx, waiterCtx.observed)
				close(release)
				if err := awaitError(t, ctx, leader); err != firstErr {
					t.Fatalf("leader error = %v, want original error", err)
				}
				if err := awaitError(t, ctx, waiter); err != firstErr {
					t.Fatalf("waiter did not receive uncached result directly: %v", err)
				}
				if err := lookup(ctx); err != nil || calls.Load() != 2 {
					t.Fatalf("context error was cached: %v; calls=%d", err, calls.Load())
				}
			})
		}
	}
}

func TestPurgeKeepsUnrelatedPendingLookup(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"did", "handle"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ident, unrelated := testIdentity("a"), testIdentity("b")
			started, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			resolve := func(ctx context.Context) (*identity.Identity, error) {
				if calls.Add(1) != 1 {
					return nil, errors.New("unrelated pending result was not retained")
				}
				close(started)
				select {
				case <-release:
					return ident, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			inner := &directoryFuncs{
				did:    func(ctx context.Context, _ syntax.DID) (*identity.Identity, error) { return resolve(ctx) },
				handle: func(ctx context.Context, _ syntax.Handle) (*identity.Identity, error) { return resolve(ctx) },
			}
			cache := NewCacheDirectory(inner, 2, 0, time.Minute, time.Minute)
			lookup := func(ctx context.Context) error {
				if kind == "handle" {
					got, err := cache.ResolveHandle(ctx, ident.Handle)
					if err != nil {
						return err
					}
					if got != ident.DID {
						return fmt.Errorf("ResolveHandle = %s, want %s", got, ident.DID)
					}
					return nil
				}
				got, err := cache.LookupDID(ctx, ident.DID)
				if err != nil {
					return err
				}
				if got != ident {
					return fmt.Errorf("LookupDID = %p, want %p", got, ident)
				}
				return nil
			}
			leader, waiter := make(chan error, 1), make(chan error, 1)
			go func() { leader <- lookup(ctx) }()
			awaitSignal(t, ctx, started)
			identifier := unrelated.DID.String()
			if kind == "handle" {
				identifier = "B.ExAmPlE"
			}
			atid, err := syntax.ParseAtIdentifier(identifier)
			if err != nil {
				t.Fatal(err)
			}
			if err := cache.Purge(ctx, atid); err != nil {
				t.Fatal(err)
			}
			waiterCtx := &observedContext{Context: ctx, observed: make(chan struct{})}
			go func() { waiter <- lookup(waiterCtx) }()
			select {
			case <-waiterCtx.observed:
			case err := <-waiter:
				t.Fatalf("unrelated purge detached pending lookup: %v", err)
			case <-ctx.Done():
				t.Fatal("unrelated pending lookup did not acquire its waiter")
			}
			close(release)
			if err := awaitError(t, ctx, leader); err != nil {
				t.Fatal(err)
			}
			if err := awaitError(t, ctx, waiter); err != nil {
				t.Fatal(err)
			}
			if err := lookup(ctx); err != nil || calls.Load() != 1 {
				t.Fatalf("unrelated pending result was not cached: %v; calls=%d", err, calls.Load())
			}
			if got, err := cache.LookupDID(ctx, ident.DID); err != nil || got != ident || calls.Load() != 1 {
				t.Fatalf("unrelated identity publication was lost: %p, %v; calls=%d", got, err, calls.Load())
			}
		})
	}
}

func TestHandlePurgeKeepsPendingIdentityWithoutHandlePrefill(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	old, current := testIdentity("a"), testIdentity("a")
	current.DID = testIdentity("b").DID
	started, release := make(chan struct{}), make(chan struct{})
	var didCalls, handleCalls atomic.Int32
	inner := &directoryFuncs{
		did: func(ctx context.Context, _ syntax.DID) (*identity.Identity, error) {
			if didCalls.Add(1) != 1 {
				return nil, errors.New("handle purge discarded pending identity")
			}
			close(started)
			select {
			case <-release:
				return old, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
		handle: func(context.Context, syntax.Handle) (*identity.Identity, error) {
			handleCalls.Add(1)
			return current, nil
		},
	}
	cache := NewCacheDirectory(inner, 2, 0, time.Minute, time.Minute)
	lookup := func(ctx context.Context) error {
		got, err := cache.LookupDID(ctx, old.DID)
		if err != nil {
			return err
		}
		if got != old {
			return fmt.Errorf("LookupDID = %p, want original identity %p", got, old)
		}
		return nil
	}
	leader, waiter := make(chan error, 1), make(chan error, 1)
	go func() { leader <- lookup(ctx) }()
	awaitSignal(t, ctx, started)
	atid, err := syntax.ParseAtIdentifier("A.ExAmPlE")
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Purge(ctx, atid); err != nil {
		t.Fatal(err)
	}
	waiterCtx := &observedContext{Context: ctx, observed: make(chan struct{})}
	go func() { waiter <- lookup(waiterCtx) }()
	select {
	case <-waiterCtx.observed:
	case err := <-waiter:
		t.Fatalf("handle purge detached pending DID lookup: %v", err)
	case <-ctx.Done():
		t.Fatal("pending DID lookup did not acquire its waiter")
	}
	close(release)
	if err := awaitError(t, ctx, leader); err != nil {
		t.Fatal(err)
	}
	if err := awaitError(t, ctx, waiter); err != nil {
		t.Fatal(err)
	}
	if err := lookup(ctx); err != nil || didCalls.Load() != 1 {
		t.Fatalf("handle purge prevented identity publication: %v; calls=%d", err, didCalls.Load())
	}
	if got, err := cache.ResolveHandle(ctx, old.Handle); err != nil || got != current.DID || handleCalls.Load() != 1 {
		t.Fatalf("pending DID lookup repopulated purged handle: %s, %v; calls=%d", got, err, handleCalls.Load())
	}
}

func TestOldCompletionCannotDetachCurrentPendingLookup(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		kind      string
		purgeKind string
	}{
		{kind: "did", purgeKind: "did"},
		{kind: "handle", purgeKind: "did"},
		{kind: "handle", purgeKind: "handle"},
	} {
		t.Run(test.kind+"/purge-"+test.purgeKind, func(t *testing.T) {
			kind := test.kind
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			old, current := testIdentity("a"), testIdentity("a")
			oldStarted, currentStarted := make(chan struct{}), make(chan struct{})
			oldRelease, currentRelease := make(chan struct{}), make(chan struct{})
			unexpected := make(chan struct{}, 1)
			var calls atomic.Int32
			resolve := func(ctx context.Context) (*identity.Identity, error) {
				switch calls.Add(1) {
				case 1:
					close(oldStarted)
					select {
					case <-oldRelease:
						return old, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				case 2:
					close(currentStarted)
					select {
					case <-currentRelease:
						return current, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				default:
					unexpected <- struct{}{}
					return nil, errors.New("current pending lookup was detached")
				}
			}
			inner := &directoryFuncs{
				did:    func(ctx context.Context, _ syntax.DID) (*identity.Identity, error) { return resolve(ctx) },
				handle: func(ctx context.Context, _ syntax.Handle) (*identity.Identity, error) { return resolve(ctx) },
			}
			cache := NewCacheDirectory(inner, 2, 0, time.Minute, time.Minute)
			lookup := cacheLookupFunc(cache, kind, old)
			oldDone, currentDone, waiterDone := make(chan error, 1), make(chan error, 1), make(chan error, 1)
			go func() { oldDone <- lookup(ctx) }()
			awaitSignal(t, ctx, oldStarted)
			// A DID purge must also fence handle work whose DID is not yet known.
			identifier := old.DID.String()
			if test.purgeKind == "handle" {
				identifier = "A.ExAmPlE"
			}
			atid, err := syntax.ParseAtIdentifier(identifier)
			if err != nil {
				t.Fatal(err)
			}
			if err := cache.Purge(ctx, atid); err != nil {
				t.Fatal(err)
			}
			go func() { currentDone <- lookup(ctx) }()
			awaitSignal(t, ctx, currentStarted)
			close(oldRelease)
			if err := awaitError(t, ctx, oldDone); err != nil {
				t.Fatalf("pre-purge caller could not finish normally: %v", err)
			}
			waiterCtx := &observedContext{Context: ctx, observed: make(chan struct{})}
			go func() { waiterDone <- lookup(waiterCtx) }()
			select {
			case <-waiterCtx.observed:
			case <-unexpected:
				t.Fatal("old completion removed the current pending lookup")
			case err := <-waiterDone:
				t.Fatalf("old completion published a result ahead of current work: %v", err)
			case <-ctx.Done():
				t.Fatal("current lookup did not acquire its waiter")
			}
			close(currentRelease)
			if err := awaitError(t, ctx, currentDone); err != nil {
				t.Fatal(err)
			}
			if err := awaitError(t, ctx, waiterDone); err != nil {
				t.Fatal(err)
			}
			if got, err := cache.LookupDID(ctx, current.DID); err != nil || got != current || calls.Load() != 2 {
				t.Fatalf("current identity was not retained: %p, %v; calls=%d", got, err, calls.Load())
			}
		})
	}
}
