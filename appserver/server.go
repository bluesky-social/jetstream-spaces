package appserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/localnet"
)

const requestTimeout = 12 * time.Second

// Backend connects the app's managed spaces, deletion markers, and saved grants.
// Its methods must support concurrent calls and honor context cancellation.
type Backend interface {
	// ListManagedSpaces returns a consistent snapshot of current managed spaces.
	// Each reference must be valid and unique. Order does not matter, and nil
	// means an empty catalogue. Server sorts a copy and handles pagination.
	// Do not modify the returned slice or its backing array after returning it.
	// Return fresh storage or an immutable snapshot when the catalogue changes.
	ListManagedSpaces(context.Context) ([]syntax.SpaceRef, error)

	// IsKnownSpace reports whether space is managed or has a retained deletion
	// marker. Server calls it after verifying a notification's signature.
	// Keep deletion markers so repeated deletion notifications can be relayed.
	IsKnownSpace(context.Context, syntax.SpaceRef) (bool, error)

	// Authorize selects an eligible saved grant and obtains a fresh delegation.
	// Server applies a 12-second deadline, or the request's earlier deadline.
	//
	// Before contacting the PDS, check that the exact requested space is managed,
	// the selected grant is not excluded, and its actual granted scope permits
	// whole-space reads. Do not infer permission from requested OAuth scopes.
	// Capture the grant's consent ID and version before starting remote work.
	//
	// After obtaining fresh proofs, check the grant ID, version, scope, and managed
	// membership again. A policy guard prevents logout or a local access change
	// from racing the response. Hold that guard, call respond immediately after
	// the final checks, and release the guard only after respond returns.
	// Server builds and writes the response inside respond.
	//
	// Call respond once, in the same call, and return its error as the final action.
	// Do not retain respond or call it from another goroutine. A nil return from
	// respond does not confirm delivery to the daemon. Once respond writes a
	// response, a later error from Authorize cannot change that response.
	//
	// To reject the request without responding, return [ErrSpaceNotManaged],
	// [ErrNoEligibleGrant], [ErrInsufficientScope], or [ErrUnavailable]. Wrapped
	// errors are supported through [errors.Is]. Other errors, or returning nil
	// without calling respond, produce a sanitized HTTP 500 response.
	Authorize(context.Context, AuthorizationRequest, func(Authorization) error) error
}

// AuthorizationRequest asks the app to select one current grant for a space.
type AuthorizationRequest struct {
	// Space is the validated DID-authority space reference from the request.
	Space syntax.SpaceRef

	// ExcludeGrantIDs lists grants already tried during this acquisition.
	// Do not select these grants. Exclusions apply only to this request, not
	// to later requests or other spaces. The list contains at most eight IDs.
	ExcludeGrantIDs []string
}

// Authorization contains fresh proofs for one daemon credential exchange.
// Never include an OAuth access token, refresh token, session, or private key.
type Authorization struct {
	// DelegationToken is the fresh token from com.atproto.space.getDelegationToken
	// for the requested space. It must be nonempty UTF-8 of at most 8192 bytes.
	DelegationToken string

	// GrantID identifies the saved consent that supplied DelegationToken.
	// Preserve it across token refreshes, and change it after new consent.
	// It must be nonempty UTF-8 of at most 256 characters and must not be
	// excluded by the request. It is an identifier, not authorization itself.
	GrantID string

	// ClientAttestation is a fresh proof signed by a confidential OAuth client
	// for the requested space authority. Public clients leave it empty.
	// When present, it must be UTF-8 of at most 8192 bytes.
	ClientAttestation string
}

var (
	// ErrSpaceNotManaged means the requested space is not in the current
	// managed catalogue. Server returns HTTP 400 with SpaceNotManaged.
	ErrSpaceNotManaged = errors.New("appserver: space not managed")

	// ErrNoEligibleGrant means no current, unexcluded grant can supply a
	// delegation. Server returns HTTP 400 with NoEligibleGrant.
	ErrNoEligibleGrant = errors.New("appserver: no eligible grant")

	// ErrInsufficientScope means candidate grants lack whole-space read scope.
	// Server returns HTTP 400 with InsufficientScope.
	ErrInsufficientScope = errors.New("appserver: insufficient scope")

	// ErrUnavailable means the app cannot obtain a proof because of a temporary
	// upstream failure. Server returns HTTP 503 with Unavailable. Do not delete
	// saved consent because of a temporary failure.
	ErrUnavailable = errors.New("appserver: unavailable")
)

// Config connects the protocol handlers to app-owned policy and storage.
// SyncURL, NotificationService, BrokerSecret, and Backend are required.
// New supplies defaults for Directory and HTTPClient.
type Config struct {
	// SyncURL is the private daemon's HTTP(S) root URL, without credentials,
	// query, or fragment. The host must be localhost or a literal loopback,
	// private, or link-local IP address. Plain HTTP requires loopback.
	SyncURL string

	// NotificationService is the app's notification DID, with an optional
	// nonempty service fragment, for example did:web:app.example#space-sync.
	// Publish its public endpoint in the app's DID document. Server uses this
	// value as the expected audience of signed authority notifications.
	NotificationService string

	// BrokerSecret is the same secret that the private daemon reads from its
	// broker file. It must be nonempty and contain no spaces, tabs, CR, or LF.
	// Trim file whitespace before passing it here. Never expose it to browsers.
	BrokerSecret string

	// Backend supplies managed spaces, deletion markers, and fresh OAuth proofs.
	Backend Backend

	// Directory resolves authority keys for signed notification checks.
	// If nil, New uses identity.DefaultDirectory(). The app remains responsible
	// for publishing its own notification service identity and endpoint.
	Directory identity.Directory

	// HTTPClient sends notifications and availability hints to SyncURL.
	// If nil, New uses a private-network client with a 12-second timeout.
	// The default client ignores environment proxies and checks resolved IPs.
	// A supplied client is copied, but its transport remains shared and under
	// the app's control. Its cookie jar is not used or modified. Redirects are
	// disabled for both default and supplied clients so credentials cannot be
	// forwarded to another endpoint.
	HTTPClient *http.Client
}

// Server serves the app side of the space-sync protocol.
// It does not open listeners, run a stream consumer, or start sync workers.
// Construct it with [New]; the zero value is not usable.
//
// A Server can handle concurrent requests. Its [Backend] and other supplied
// dependencies must also support concurrent use. Register its public
// and private routes on listeners with the appropriate access restrictions.
type Server struct {
	syncURL             url.URL
	notificationService string
	brokerHash          [sha256.Size]byte
	brokerSecret        string
	backend             Backend
	directory           identity.Directory
	client              *http.Client
}

// New validates cfg and returns a Server without making network requests.
// See [Config] for required fields, defaults, and private-network restrictions.
// Mount the returned server with [Server.RegisterPublic] and
// [Server.RegisterPrivate]. The app owns its listeners and their shutdown.
func New(cfg Config) (*Server, error) {
	if cfg.Backend == nil {
		return nil, errors.New("appserver: backend is required")
	}
	if cfg.BrokerSecret == "" || strings.ContainsAny(cfg.BrokerSecret, " \t\r\n") {
		return nil, errors.New("appserver: invalid broker secret")
	}
	root, err := localnet.LocalRootURL(cfg.SyncURL)
	if err != nil {
		return nil, errors.New("appserver: invalid private sync URL")
	}
	parts := strings.SplitN(cfg.NotificationService, "#", 3)
	if _, err := syntax.ParseDID(parts[0]); err != nil {
		return nil, errors.New("appserver: invalid notification service DID")
	}
	if len(parts) > 2 || (len(parts) == 2 && parts[1] == "") || strings.ContainsAny(cfg.NotificationService, " \t\r\n") {
		return nil, errors.New("appserver: invalid notification service fragment")
	}
	directory := cfg.Directory
	if directory == nil {
		directory = identity.DefaultDirectory()
	}
	var client *http.Client
	if cfg.HTTPClient != nil {
		copy := *cfg.HTTPClient
		copy.Jar = nil
		client = &copy
	} else {
		client = localnet.HTTPClient(requestTimeout)
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Server{
		syncURL: *root, notificationService: cfg.NotificationService,
		brokerHash: sha256.Sum256([]byte(cfg.BrokerSecret)), brokerSecret: cfg.BrokerSecret,
		backend: cfg.Backend, directory: directory, client: client,
	}, nil
}

// RegisterPublic adds the signed authority notification routes to mux:
//
//	POST /xrpc/com.atproto.space.notifyWrite
//	POST /xrpc/com.atproto.space.notifySpaceDeleted
//
// Serve these routes at the public endpoint advertised by NotificationService.
// They use authority signatures, not browser sessions or the broker secret.
// Server checks the signature, issuer, audience, method, time, and known-space
// membership before forwarding the original body and authorization header.
// A daemon failure returns HTTP 503 rather than acknowledging delivery.
//
// Do not put an interactive login requirement in front of these callbacks.
// The app must configure HTTP read and write timeouts and any request limits
// needed outside these handlers. Register each route only once per mux.
// If a route conflicts with an existing registration, RegisterPublic returns
// an error. Earlier routes can remain registered.
func (s *Server) RegisterPublic(mux *http.ServeMux) error {
	if err := registerRoute(mux, "RegisterPublic", "POST /xrpc/com.atproto.space.notifyWrite", s.notification); err != nil {
		return err
	}
	return registerRoute(mux, "RegisterPublic", "POST /xrpc/com.atproto.space.notifySpaceDeleted", s.notification)
}

// RegisterPrivate adds the daemon-facing app routes to mux:
//
//	GET  /xrpc/network.bsky.spacesync.listManagedSpaces
//	POST /xrpc/network.bsky.spacesync.getAuthorization
//
// The catalogue has no built-in authentication. Keep mux on a trusted listener
// or apply equivalent network restrictions. The authorization route requires
// BrokerSecret before reading the request body or calling [Backend.Authorize].
// Neither route uses browser cookies. Register each route only once per mux.
// If a route conflicts with an existing registration, RegisterPrivate returns
// an error. Earlier routes can remain registered.
func (s *Server) RegisterPrivate(mux *http.ServeMux) error {
	if err := registerRoute(mux, "RegisterPrivate", "GET /xrpc/network.bsky.spacesync.listManagedSpaces", s.listManagedSpaces); err != nil {
		return err
	}
	return registerRoute(mux, "RegisterPrivate", "POST /xrpc/network.bsky.spacesync.getAuthorization", s.getAuthorization)
}

func registerRoute(mux *http.ServeMux, method, pattern string, handler http.HandlerFunc) (err error) {
	if mux == nil {
		return fmt.Errorf("appserver.%s: router is nil; pass a router from http.NewServeMux", method)
	}
	defer func() {
		// Recover is the only way to catch double-registration on an http.ServeMux;
		// it provides no API that returns registration errors.
		if recovered := recover(); recovered != nil {
			if _, ok := recovered.(runtime.Error); ok {
				panic(recovered)
			}
			err = fmt.Errorf("appserver.%s: cannot register route %q because another route on this router conflicts with it. Check for a repeated %s call or a conflicting app route", method, pattern, method)
		}
	}()
	mux.HandleFunc(pattern, handler)
	return nil
}

func protocolError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code})
}

func writeJSON(w http.ResponseWriter, body []byte) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}

func decodeJSON(raw []byte, dst any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return errors.New("expected one JSON object")
	}
	return nil
}

func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || r.URL.RawQuery != "" {
		protocolError(w, http.StatusBadRequest, "InvalidRequest")
		return nil, false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		protocolError(w, http.StatusBadRequest, "InvalidRequest")
		return nil, false
	}
	return body, true
}

func bearer(r *http.Request) (string, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	parts := strings.Split(values[0], " ")
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || parts[1] == "" {
		return "", false
	}
	return parts[1], true
}
