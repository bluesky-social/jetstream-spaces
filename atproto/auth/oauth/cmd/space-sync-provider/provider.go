package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/api/spacesync"
	"github.com/gorilla/sessions"
)

type grant struct {
	ID        string
	DID       syntax.DID
	SessionID string
	Version   uint64
	Scopes    []string
}

type server struct {
	OAuth   *oauth.ClientApp
	Cookies *sessions.CookieStore
	Brokers [][32]byte
	Allowed map[string]bool
	Root    string
	mu      sync.RWMutex
	Grants  map[string]grant
	version uint64
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.home)
	mux.HandleFunc("POST /oauth/login", s.login)
	mux.HandleFunc("GET /oauth/callback", s.callback)
	mux.HandleFunc("POST /oauth/logout", s.logout)
	mux.HandleFunc("GET /oauth/client-metadata.json", s.metadata)
	mux.HandleFunc("GET /oauth/jwks.json", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, http.StatusOK, s.OAuth.Config.PublicJWKS()) })
	mux.HandleFunc("POST /xrpc/network.bsky.spacesync.getAuthorization", s.authorization)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}
func xrpcError(w http.ResponseWriter, status int, name string) {
	writeJSON(w, status, map[string]string{"error": name})
}

func (s *server) brokerAuthorized(r *http.Request) bool {
	values := r.Header.Values("Authorization")
	if len(values) != 1 || !strings.HasPrefix(values[0], "Bearer ") {
		return false
	}
	candidate := sha256.Sum256([]byte(strings.TrimPrefix(values[0], "Bearer ")))
	accepted := 0
	for _, expected := range s.Brokers {
		accepted |= subtle.ConstantTimeCompare(candidate[:], expected[:])
	}
	return accepted == 1
}

func (s *server) addGrant(data oauth.ClientSessionData) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Each login replaces the app's previous grant for the same account. Fence
	// calls that selected it before the login/consent change completed.
	for id, old := range s.Grants {
		if old.DID == data.AccountDID {
			delete(s.Grants, id)
		}
	}
	s.version++
	g := grant{ID: randomID(), DID: data.AccountDID, SessionID: data.SessionID, Version: s.version, Scopes: append([]string(nil), data.Scopes...)}
	s.Grants[g.ID] = g
	return g.ID
}

func (s *server) sessionSaved(data oauth.ClientSessionData) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, g := range s.Grants {
		if g.DID == data.AccountDID && g.SessionID == data.SessionID && !slices.Equal(g.Scopes, data.Scopes) {
			s.version++
			g.Version = s.version
			g.Scopes = append([]string(nil), data.Scopes...)
			s.Grants[id] = g
		}
	}
}

func (s *server) authorization(w http.ResponseWriter, r *http.Request) {
	if !s.brokerAuthorized(r) {
		xrpcError(w, http.StatusUnauthorized, "AuthenticationRequired")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	var input spacesync.SpacesyncGetAuthorization_Input
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		xrpcError(w, 400, "InvalidRequest")
		return
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		xrpcError(w, 400, "InvalidRequest")
		return
	}
	space, err := syntax.ParseSpaceRef(input.Space)
	if err != nil || len(input.ExcludeGrantIds) > 8 {
		xrpcError(w, 400, "InvalidRequest")
		return
	}
	selectedGrant := ""
	defer func() { slog.Info("space authorization", "space", space, "grant_id", selectedGrant) }()
	for _, id := range input.ExcludeGrantIds {
		if len(id) > 256 {
			xrpcError(w, 400, "InvalidRequest")
			return
		}
	}
	if !s.Allowed[space.String()] {
		xrpcError(w, 400, "SpaceNotManaged")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	s.mu.RLock()
	candidates := make([]grant, 0, len(s.Grants))
	for _, g := range s.Grants {
		if !slices.Contains(input.ExcludeGrantIds, g.ID) {
			candidates = append(candidates, g)
		}
	}
	s.mu.RUnlock()
	slices.SortFunc(candidates, func(a, b grant) int { return strings.Compare(a.ID, b.ID) })
	insufficientScope := false
	for _, g := range candidates {
		selectedGrant = g.ID
		sess, err := s.OAuth.ResumeSession(ctx, g.DID, g.SessionID)
		if err != nil {
			continue
		}
		data := sess.SessionData()
		if !auth.ScopeAllowsSpaceRead(data.Scopes, g.DID, space) {
			insufficientScope = true
			continue
		}
		delegation, err := atproto.SpaceGetDelegationToken(ctx, sess.APIClient(), space.String())
		if err != nil {
			if errors.Is(err, oauth.ErrGrantRevoked) {
				s.mu.Lock()
				if current, ok := s.Grants[g.ID]; ok && current.Version == g.Version {
					delete(s.Grants, g.ID)
				}
				s.mu.Unlock()
				continue
			}
			var apiErr *atclient.APIError
			if errors.As(err, &apiErr) && apiErr.Name == "InsufficientScope" {
				insufficientScope = true
				continue
			}
			xrpcError(w, http.StatusServiceUnavailable, "UpstreamUnavailable")
			return
		}
		// A refresh can narrow the scope. Do not return a token selected using
		// obsolete consent, even if the earlier PDS request happened to succeed.
		if !auth.ScopeAllowsSpaceRead(sess.SessionData().Scopes, g.DID, space) {
			insufficientScope = true
			continue
		}
		output := spacesync.SpacesyncGetAuthorization_Output{Space: space.String(), DelegationToken: delegation.Token, GrantId: g.ID}
		if s.OAuth.Config.IsConfidential() {
			attestation, err := s.OAuth.Config.NewClientAttestation(space.SpaceAuthority())
			if err != nil {
				xrpcError(w, 500, "InternalServerError")
				return
			}
			output.ClientAttestation = &attestation
		}
		if len(output.DelegationToken) == 0 || len(output.DelegationToken) > 8192 {
			xrpcError(w, 503, "UpstreamUnavailable")
			return
		}
		s.mu.RLock()
		current, ok := s.Grants[g.ID]
		if !ok || current.Version != g.Version {
			s.mu.RUnlock()
			continue
		}
		// Hold the read lock through publication: logout/reconsent cannot cross
		// the version check and leak a result from a superseded grant.
		writeJSON(w, http.StatusOK, output)
		s.mu.RUnlock()
		return
	}
	if insufficientScope {
		xrpcError(w, 400, "InsufficientScope")
	} else {
		xrpcError(w, 400, "NoEligibleGrant")
	}
}
