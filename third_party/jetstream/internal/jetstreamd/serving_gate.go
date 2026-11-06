package jetstreamd

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/bluesky-social/jetstream/internal/endpoint"
)

type Route struct {
	Pattern string
	Handler http.Handler
}

// ServingGate coordinates privacy rewrites with every in-flight data request,
// including hijacked websocket handlers. Source/control routes do not use it.
type ServingGate struct {
	mu      sync.Mutex
	ready   bool
	purging bool
	next    uint64
	active  map[uint64]context.CancelFunc
	changed chan struct{}
}

func NewServingGate() *ServingGate {
	return &ServingGate{active: make(map[uint64]context.CancelFunc), changed: make(chan struct{})}
}
func (g *ServingGate) Ready() bool { g.mu.Lock(); defer g.mu.Unlock(); return g.ready && !g.purging }
func (g *ServingGate) SetReady(ready bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ready = ready
	g.signalLocked()
}
func (g *ServingGate) EndPurge() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.purging = false
	g.signalLocked()
}

func (g *ServingGate) signalLocked() { old := g.changed; g.changed = make(chan struct{}); close(old) }

// CloseAdmission immediately cancels payload serving for a synced accepted
// deletion receipt. Draining waits for the later canonical marker's purge.
func (g *ServingGate) CloseAdmission() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.purging = true
	for _, cancel := range g.active {
		cancel()
	}
	g.signalLocked()
}

func (g *ServingGate) WaitReady(ctx context.Context) error {
	for {
		g.mu.Lock()
		if g.ready && !g.purging {
			g.mu.Unlock()
			return ctx.Err()
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type deniedServingKey struct{}

// CheckReady preserves the admission decision for requests forwarded only for
// protocol validation, even if a purge finishes before the handler checks it.
func (g *ServingGate) CheckReady(ctx context.Context) error {
	if g == nil {
		return nil
	}
	if ctx.Value(deniedServingKey{}) != nil || !g.Ready() {
		return errors.New("source recovery or purge in progress")
	}
	return nil
}

// BeginPurge fails closed. The caller must only EndPurge after durable rewrite,
// metadata cleanup, cache invalidation and recovery-intent completion succeed.
func (g *ServingGate) BeginPurge(ctx context.Context) error {
	g.CloseAdmission()
	g.mu.Lock()
	for len(g.active) > 0 {
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
		g.mu.Lock()
	}
	g.mu.Unlock()
	return ctx.Err()
}

func (g *ServingGate) Wrap(next http.Handler) http.Handler { return g.wrap(next, false) }

// WrapValidated lets protocol validation precede readiness errors. The next
// handler MUST call CheckReady with the request context before artifact reads or upgrades.
func (g *ServingGate) WrapValidated(next http.Handler) http.Handler { return g.wrap(next, true) }

func (g *ServingGate) wrap(next http.Handler, validateBlocked bool) http.Handler {
	if g == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Capability discovery and dictionaries contain no scoped payload.
		if r.URL.Path == "/xrpc/network.bsky.jetstream.getCapabilities" || r.URL.Path == endpoint.Public.Path(endpoint.GetZstdDictionary) || r.URL.Path == endpoint.Spaces.Path(endpoint.GetZstdDictionary) {
			next.ServeHTTP(w, r)
			return
		}
		g.mu.Lock()
		if !g.ready || g.purging {
			g.mu.Unlock()
			if validateBlocked {
				next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), deniedServingKey{}, true)))
			} else {
				http.Error(w, "archive recovery or purge in progress", http.StatusServiceUnavailable)
			}
			return
		}
		ctx, cancel := context.WithCancel(r.Context())
		g.next++
		id := g.next
		g.active[id] = cancel
		g.mu.Unlock()
		// Cancelled websocket request contexts close their hijacked transport;
		// artifact HTTP writes also receive an immediate socket deadline.
		stop := context.AfterFunc(ctx, func() { _ = http.NewResponseController(w).SetWriteDeadline(time.Now()) })
		defer func() {
			stop()
			cancel()
			g.mu.Lock()
			delete(g.active, id)
			old := g.changed
			g.changed = make(chan struct{})
			close(old)
			g.mu.Unlock()
		}()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
