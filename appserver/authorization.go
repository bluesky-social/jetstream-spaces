package appserver

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"sync"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

const authorizationRequestLimit = 16 << 10
const authorizationResponseLimit = 64 << 10

func (s *Server) getAuthorization(w http.ResponseWriter, r *http.Request) {
	secret, ok := bearer(r)
	provided := sha256.Sum256([]byte(secret))
	// Authentication precedes even content-type checks and body reads.
	if !ok || subtle.ConstantTimeCompare(provided[:], s.brokerHash[:]) != 1 {
		protocolError(w, http.StatusUnauthorized, "AuthenticationRequired")
		return
	}
	body, ok := readBody(w, r, authorizationRequestLimit)
	if !ok {
		return
	}
	var input struct {
		Space           string   `json:"space"`
		ExcludeGrantIDs []string `json:"excludeGrantIds,omitempty"`
	}
	if decodeJSON(body, &input) != nil || len(input.ExcludeGrantIDs) > 8 {
		protocolError(w, http.StatusBadRequest, "InvalidRequest")
		return
	}
	for _, id := range input.ExcludeGrantIDs {
		if utf8.RuneCountInString(id) > 256 {
			protocolError(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
	}
	ref, err := syntax.ParseSpaceRef(input.Space)
	if err != nil {
		protocolError(w, http.StatusBadRequest, "InvalidRequest")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	// The callback writes the response before returning to the app's policy
	// guard. It must not schedule work or defer serialization until Authorize
	// returns. A closed callback cannot write after its request has completed.
	var mu sync.Mutex
	active, called, responded := true, false, false
	var callbackErr error
	err = s.backend.Authorize(ctx, AuthorizationRequest{Space: ref, ExcludeGrantIDs: slices.Clone(input.ExcludeGrantIDs)}, func(value Authorization) error {
		mu.Lock()
		defer mu.Unlock()
		if !active || called {
			return errors.New("appserver: authorization callback is no longer available")
		}
		called = true
		if value.DelegationToken == "" || len(value.DelegationToken) > 8192 || !utf8.ValidString(value.DelegationToken) {
			callbackErr = ErrUnavailable
			return callbackErr
		}
		if value.GrantID == "" || !utf8.ValidString(value.GrantID) || utf8.RuneCountInString(value.GrantID) > 256 ||
			len(value.ClientAttestation) > 8192 || !utf8.ValidString(value.ClientAttestation) {
			callbackErr = errors.New("appserver: invalid authorization response")
			return callbackErr
		}
		if slices.Contains(input.ExcludeGrantIDs, value.GrantID) {
			callbackErr = ErrNoEligibleGrant
			return callbackErr
		}
		out := struct {
			Space             string `json:"space"`
			DelegationToken   string `json:"delegationToken"`
			GrantID           string `json:"grantId"`
			ClientAttestation string `json:"clientAttestation,omitempty"`
		}{input.Space, value.DelegationToken, value.GrantID, value.ClientAttestation}
		encoded, err := json.Marshal(out)
		if err != nil || len(encoded) > authorizationResponseLimit {
			callbackErr = errors.New("appserver: invalid authorization response")
			return callbackErr
		}
		writeJSON(w, encoded)
		responded = true
		return nil
	})
	mu.Lock()
	active = false
	defer mu.Unlock()
	if responded {
		return
	}
	if callbackErr != nil {
		err = callbackErr
	}
	switch {
	case errors.Is(err, ErrSpaceNotManaged):
		protocolError(w, http.StatusBadRequest, "SpaceNotManaged")
	case errors.Is(err, ErrNoEligibleGrant):
		protocolError(w, http.StatusBadRequest, "NoEligibleGrant")
	case errors.Is(err, ErrInsufficientScope):
		protocolError(w, http.StatusBadRequest, "InsufficientScope")
	case errors.Is(err, ErrUnavailable):
		protocolError(w, http.StatusServiceUnavailable, "Unavailable")
	default:
		protocolError(w, http.StatusInternalServerError, "InternalServerError")
	}
}
