package appclient

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/internal/appwire"
	"github.com/bluesky-social/space-sync/localnet"
	"github.com/bluesky-social/space-sync/protocol"
)

const requestTimeout = protocol.RequestTimeout

// Backend connects app-owned membership and saved grants. Methods must support
// concurrent calls and context cancellation.
type Backend interface {
	// ListManagedSpaces returns a consistent, immutable snapshot of unique valid
	// references. Client calls it once per traversal and pages through a sorted
	// copy. The snapshot stays fixed until traversal completion or expiry.
	// A nil result means empty. Authorize must check current membership separately.
	ListManagedSpaces(context.Context) ([]syntax.SpaceRef, error)
	// Authorize selects a current unexcluded grant whose actual scope allows
	// whole-space reads, then obtains fresh proofs. Capture consent ID and version
	// before remote work. Recheck membership, version, ID and scope afterward.
	// Hold the app policy guard through respond: it writes synchronously before
	// returning. Call it once, on this goroutine, and return its error as the last
	// action. Never retain it. A nil return does not confirm daemon delivery.
	// Return a sentinel error to reject; other failures are sanitized.
	Authorize(context.Context, AuthorizationRequest, func(Authorization) error) error
}

// AuthorizationRequest asks for one current saved grant.
type AuthorizationRequest struct {
	Space syntax.SpaceRef
	// ExcludeGrantIDs applies only to this request, and contains at most eight IDs.
	ExcludeGrantIDs []string
}

// Authorization contains fresh proofs, never OAuth tokens or private keys.
type Authorization struct {
	// DelegationToken is nonempty UTF-8, at most 8192 bytes.
	DelegationToken string
	// GrantID is the stable consent ID, nonempty UTF-8, at most 256 characters.
	GrantID string
	// ClientAttestation is optional UTF-8, at most 8192 bytes.
	ClientAttestation string
}

var (
	ErrSpaceNotManaged   = errors.New("appclient: space not managed")
	ErrNoEligibleGrant   = errors.New("appclient: no eligible grant")
	ErrInsufficientScope = errors.New("appclient: insufficient scope")
	ErrUnavailable       = errors.New("appclient: unavailable")
)

// Config connects the local daemon to app-owned policy and storage.
type Config struct {
	// SyncURL is the daemon's HTTP(S) root on localhost or a literal local IP.
	// The connection upgrades to WebSocket at /app. Local HTTP is allowed.
	SyncURL string
	// BrokerSecret is the shared nonempty ASCII token secret.
	BrokerSecret string
	// SpaceTypes optionally limits this control connection to exact type NSIDs.
	// Nil uses the existing exclusive plain /app connection.
	SpaceTypes []string
	Backend    Backend
}

// Client opens an authenticated local WebSocket and serves app requests.
// Construct with New, then call Run once, usually in a background goroutine.
// NotifySpaceAvailable can run concurrently with Run and other notifications.
// The transport serves incoming requests concurrently, so Backend must support
// concurrent calls too.
type Client struct {
	syncURL      string
	brokerSecret string
	backend      Backend
	scope        appwire.Scope

	// mu protects running and caller across Run and notification goroutines.
	// Never hold it during network or backend calls. catalogue has its own lock.
	mu      sync.Mutex
	running bool
	caller  appwire.Caller

	catalogue cataloguePages
}

// New validates configuration without making network requests.
func New(cfg Config) (*Client, error) {
	scope, err := appwire.ParseScope(cfg.SpaceTypes)
	if err != nil {
		return nil, err
	}
	if cfg.Backend == nil {
		return nil, errors.New("appclient: backend is required")
	}
	if !appwire.ValidSecret(cfg.BrokerSecret) {
		return nil, errors.New("appclient: invalid broker secret")
	}
	root, err := localnet.LocalRootURL(cfg.SyncURL)
	if err != nil {
		return nil, errors.New("appclient: invalid private sync URL")
	}
	return &Client{
		syncURL: root.String(), brokerSecret: cfg.BrokerSecret, backend: cfg.Backend,
		scope:     scope,
		catalogue: newCataloguePages(cfg.Backend.ListManagedSpaces),
	}, nil
}

// Run reconnects until ctx ends. Concurrent Run calls are rejected.
func (s *Client) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return errors.New("appclient: already running")
	}
	s.running = true
	s.mu.Unlock()
	defer func() {
		s.catalogue.clear()
		s.mu.Lock()
		s.running = false
		s.caller = nil
		s.mu.Unlock()
	}()
	return appwire.RunScoped(ctx, s.syncURL, s.brokerSecret, s.scope.Types(), s.handleRequest, func(c appwire.Caller) func() {
		s.mu.Lock()
		s.caller = c
		s.mu.Unlock()
		return s.catalogue.clear
	})
}

// NotifySpaceAvailable sends a durable hint; it does not grant membership.
// With no live connection it returns Unavailable. Hints are not replayed.
func (s *Client) NotifySpaceAvailable(ctx context.Context, ref syntax.SpaceRef) error {
	if _, err := syntax.ParseSpaceRef(ref.String()); err != nil {
		return &protocol.Error{Code: protocol.CodeInvalidRequest}
	}
	if !s.scope.Allows(ref) {
		return &protocol.Error{Code: protocol.CodeSpaceNotManaged}
	}
	// Copy the connection under mu, then release it before the network call.
	// The connection can close after this point. Call handles that case.
	s.mu.Lock()
	caller := s.caller
	s.mu.Unlock()
	if caller == nil {
		return &protocol.Error{Code: protocol.CodeUnavailable}
	}
	var result struct{}
	return caller.Call(ctx, protocol.MethodNotifySpaceAvailable, protocol.NotifySpaceAvailableParams{Space: ref.String()}, &result)
}

func (s *Client) handleRequest(ctx context.Context, method string, raw json.RawMessage, respond func(any) error) error {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	switch method {
	case protocol.MethodListManagedSpaces:
		return s.catalogue.listManagedSpaces(ctx, raw, respond)
	case protocol.MethodGetAuthorization:
		return s.getAuthorization(ctx, raw, respond)
	default:
		return &protocol.Error{Code: protocol.CodeMethodNotFound}
	}
}
