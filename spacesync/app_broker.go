package spacesync

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/internal/appwire"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/bluesky-social/space-sync/protocol"
	"github.com/coder/websocket"
)

// appBroker admits authenticated connections with disjoint scopes. Mount it only on a
// private listener. Close also waits for connection handlers to stop.
type appBroker struct {
	secret           [sha256.Size]byte
	handler          appwire.Handler
	onConnect        func()
	onCatalogueError func(error)

	mu          sync.Mutex
	connections map[*appSession]struct{}
	refresh     sync.Mutex
	state       *archive.State
	cached      catalogue
	cacheReady  bool
	scoped      bool
	closed      bool
	sessions    sync.WaitGroup
}

type appSession struct {
	scope appwire.Scope
	peer  *appwire.Peer // nil while its scopes are reserved for the upgrade
}

// newAppBroker creates a private app endpoint. onConnect must not block.
func newAppBroker(secret string, handler appwire.Handler, onConnect func()) (*appBroker, error) {
	if !appwire.ValidSecret(secret) {
		return nil, errors.New("spacesync: broker secret must be a nonempty ASCII token")
	}
	return &appBroker{secret: sha256.Sum256([]byte("Bearer " + secret)), handler: handler, onConnect: onConnect, connections: make(map[*appSession]struct{}), cached: catalogue{spaces: make(map[syntax.SpaceRef]struct{})}}, nil
}

func (b *appBroker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != protocol.Path || r.URL.RawPath != "" || (r.URL.RawQuery == "" && r.URL.ForceQuery) {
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
	// ParseQuery reports malformed escapes, unlike URL.Query.
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		http.Error(w, "Invalid scope query", http.StatusBadRequest)
		return
	}
	for name := range query {
		if name != "spaceTypes" {
			http.NotFound(w, r)
			return
		}
	}
	scope, err := appwire.ParseScope(query["spaceTypes"])
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	session := &appSession{scope: scope}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		http.Error(w, "Unavailable", http.StatusServiceUnavailable)
		return
	}
	for previous := range b.connections {
		if previous.peer != nil && previous.peer.Closed() {
			continue
		}
		if previous.scope.Overlaps(scope) {
			b.mu.Unlock()
			http.Error(w, "An app already covers these space types", http.StatusConflict)
			return
		}
	}
	b.connections[session] = struct{}{}
	b.sessions.Add(1)
	b.mu.Unlock()
	defer b.sessions.Done()
	defer func() { b.mu.Lock(); delete(b.connections, session); b.mu.Unlock() }()

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol.Subprotocol}})
	b.mu.Lock()
	if err != nil {
		b.mu.Unlock()
		return
	}
	if b.closed {
		b.mu.Unlock()
		_ = conn.CloseNow()
		return
	}
	connection := appwire.NewPeer(context.Background(), conn, func(ctx context.Context, method string, raw json.RawMessage, respond func(any) error) error {
		if !b.current(session) {
			return &protocol.Error{Code: protocol.CodeUnavailable}
		}
		if method == protocol.MethodNotifySpaceAvailable && session.scope != nil {
			var input protocol.NotifySpaceAvailableParams
			if appwire.Decode(raw, &input) != nil {
				return &protocol.Error{Code: protocol.CodeInvalidRequest}
			}
			ref, err := syntax.ParseSpaceRef(input.Space)
			if err != nil {
				return &protocol.Error{Code: protocol.CodeInvalidRequest}
			}
			if !session.scope.Allows(ref) {
				return &protocol.Error{Code: protocol.CodeSpaceNotManaged}
			}
		}
		if b.handler == nil {
			return &protocol.Error{Code: protocol.CodeMethodNotFound}
		}
		return b.handler(ctx, method, raw, respond)
	})
	session.peer = connection
	connection.Start()
	b.mu.Unlock()
	if b.onConnect != nil {
		b.onConnect()
	}
	<-connection.Done()
}

func appBrokerOffersSubprotocol(r *http.Request) bool {
	for _, value := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, offered := range strings.Split(value, ",") {
			if strings.TrimSpace(offered) == protocol.Subprotocol {
				return true
			}
		}
	}
	return false
}

// current prevents late replies and draining handlers from claiming a successor's scope.
func (b *appBroker) current(session *appSession) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.currentLocked(session)
}
func (b *appBroker) currentLocked(session *appSession) bool {
	_, ok := b.connections[session]
	return ok && !b.closed && session.peer != nil && !session.peer.Closed()
}

func (b *appBroker) Call(ctx context.Context, method string, params any, result any) error {
	var ref syntax.SpaceRef
	if method == protocol.MethodGetAuthorization {
		raw, err := json.Marshal(params)
		var input protocol.GetAuthorizationParams
		if err != nil || json.Unmarshal(raw, &input) != nil {
			return &protocol.Error{Code: protocol.CodeInvalidRequest}
		}
		ref, err = syntax.ParseSpaceRef(input.Space)
		if err != nil {
			return &protocol.Error{Code: protocol.CodeInvalidRequest}
		}
	}
	b.mu.Lock()
	var selected *appSession
	for session := range b.connections {
		if b.currentLocked(session) && (session.scope == nil || (ref != "" && session.scope.Allows(ref))) {
			selected = session
			break
		}
	}
	b.mu.Unlock()
	if selected == nil {
		return &protocol.Error{Code: protocol.CodeUnavailable}
	}
	if err := selected.peer.Call(ctx, method, params, result); err != nil {
		return err
	}
	if !b.current(selected) {
		return &protocol.Error{Code: protocol.CodeUnavailable}
	}
	return nil
}

// Close rejects new connections, cancels pending requests, and stops handlers.
func (b *appBroker) Close() error {
	b.mu.Lock()
	b.closed = true
	var peers []*appwire.Peer
	for session := range b.connections {
		if session.peer != nil {
			peers = append(peers, session.peer)
		}
	}
	b.mu.Unlock()
	for _, peer := range peers {
		peer.Close()
	}
	b.sessions.Wait()
	return nil
}
