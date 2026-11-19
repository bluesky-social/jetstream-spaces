package jetstreamspaces

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"
	"sync"

	"github.com/bluesky-social/jetstream-spaces/internal/appwire"
	"github.com/bluesky-social/jetstream-spaces/protocol"
	"github.com/coder/websocket"
)

// appBroker accepts one authenticated app connection at protocol.Path. Mount it only on a
// private listener. Close also waits for connection handlers to stop.
type appBroker struct {
	secret    [sha256.Size]byte
	handler   appwire.Handler
	onConnect func()

	mu        sync.Mutex
	active    *appwire.Peer
	accepting bool
	closed    bool
	sessions  sync.WaitGroup
}

// newAppBroker creates a private app endpoint. onConnect must not block.
func newAppBroker(secret string, handler appwire.Handler, onConnect func()) (*appBroker, error) {
	if !appwire.ValidSecret(secret) {
		return nil, errors.New("jetstreamspaces: broker secret must be a nonempty ASCII token")
	}
	return &appBroker{secret: sha256.Sum256([]byte("Bearer " + secret)), handler: handler, onConnect: onConnect}, nil
}

func (b *appBroker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != protocol.Path || r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.ForceQuery {
		http.NotFound(w, r)
		return
	}
	// Authenticate before any upgrade or active-connection state change.
	authorization := r.Header.Values("Authorization")
	var supplied [sha256.Size]byte
	if len(authorization) == 1 {
		supplied = sha256.Sum256([]byte(authorization[0]))
	}
	if len(authorization) != 1 || subtle.ConstantTimeCompare(b.secret[:], supplied[:]) != 1 {
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	if _, present := r.Header["Origin"]; present {
		http.Error(w, "Origin is not allowed", http.StatusForbidden)
		return
	}
	if !appBrokerOffersSubprotocol(r) {
		http.Error(w, "Required WebSocket subprotocol is missing", http.StatusBadRequest)
		return
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		http.Error(w, "Unavailable", http.StatusServiceUnavailable)
		return
	}
	if b.accepting || (b.active != nil && !b.active.Closed()) {
		b.mu.Unlock()
		http.Error(w, "An app is already connected", http.StatusConflict)
		return
	}
	b.accepting = true
	b.sessions.Add(1)
	b.mu.Unlock()
	defer b.sessions.Done()

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol.Subprotocol}})
	b.mu.Lock()
	b.accepting = false
	if err != nil {
		b.mu.Unlock()
		return
	}
	if b.closed {
		b.mu.Unlock()
		_ = conn.CloseNow()
		return
	}
	connection := appwire.NewPeer(context.Background(), conn, b.handler)
	b.active = connection
	connection.Start()
	b.mu.Unlock()
	if b.onConnect != nil {
		b.onConnect()
	}
	<-connection.Done()
	b.mu.Lock()
	// A disconnected session can still be draining handlers when its successor
	// connects. Its cleanup must never clear the successor's ownership.
	if b.active == connection {
		b.active = nil
	}
	b.mu.Unlock()
}

func appBrokerOffersSubprotocol(r *http.Request) bool {
	for _, value := range r.Header.Values("Sec-WebSocket-Protocol") {
		for offered := range strings.SplitSeq(value, ",") {
			if strings.TrimSpace(offered) == protocol.Subprotocol {
				return true
			}
		}
	}
	return false
}

func (b *appBroker) Call(ctx context.Context, method string, params any, result any) error {
	b.mu.Lock()
	connection := b.active
	closed := b.closed
	b.mu.Unlock()
	if closed || connection == nil {
		return &protocol.Error{Code: protocol.CodeUnavailable}
	}
	return connection.Call(ctx, method, params, result)
}

// Close rejects new connections, cancels pending requests, and stops handlers.
func (b *appBroker) Close() error {
	b.mu.Lock()
	b.closed = true
	connection := b.active
	b.mu.Unlock()
	if connection != nil {
		connection.Close()
	}
	b.sessions.Wait()
	return nil
}
