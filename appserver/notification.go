package appserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

func (s *Server) notification(w http.ResponseWriter, r *http.Request) {
	body, ok := readBody(w, r, 32<<10)
	if !ok {
		return
	}
	method := strings.TrimPrefix(r.URL.Path, "/xrpc/")
	var space string
	switch method {
	case "com.atproto.space.notifyWrite":
		var input atproto.SpaceNotifyWrite_Input
		if decodeJSON(body, &input) != nil {
			protocolError(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		if _, err := syntax.ParseDID(input.Repo); err != nil {
			protocolError(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		if _, err := syntax.ParseTID(input.RepoRev); err != nil {
			protocolError(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		for _, rev := range []*string{input.SpaceRev, input.PrevSpaceRev} {
			if rev != nil {
				if _, err := syntax.ParseTID(*rev); err != nil {
					protocolError(w, http.StatusBadRequest, "InvalidRequest")
					return
				}
			}
		}
		if len(input.Data) != sha256.Size {
			protocolError(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		space = input.Space
	case "com.atproto.space.notifySpaceDeleted":
		var input atproto.SpaceNotifySpaceDeleted_Input
		if decodeJSON(body, &input) != nil {
			protocolError(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		space = input.Space
	default:
		protocolError(w, http.StatusBadRequest, "InvalidRequest")
		return
	}
	ref, err := syntax.ParseSpaceRef(space)
	if err != nil {
		protocolError(w, http.StatusBadRequest, "InvalidRequest")
		return
	}
	token, ok := bearer(r)
	if !ok {
		protocolError(w, http.StatusUnauthorized, "AuthenticationRequired")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	if method == "com.atproto.space.notifySpaceDeleted" {
		if err := s.directory.Purge(ctx, ref.SpaceAuthority().AtIdentifier()); err != nil {
			protocolError(w, http.StatusServiceUnavailable, "Unavailable")
			return
		}
	}
	validator := auth.ServiceAuthValidator{Audience: s.notificationService, Dir: s.directory}
	if spaces.VerifyNotificationAuth(ctx, &validator, token, syntax.NSID(method), ref.SpaceAuthority()) != nil {
		protocolError(w, http.StatusUnauthorized, "AuthenticationRequired")
		return
	}
	known, err := s.backend.IsKnownSpace(ctx, ref)
	if err != nil {
		protocolError(w, http.StatusInternalServerError, "InternalServerError")
		return
	}
	if !known {
		protocolError(w, http.StatusBadRequest, "SpaceNotFound")
		return
	}
	target := s.syncURL
	target.Path = "/xrpc/" + method
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	if err != nil {
		protocolError(w, http.StatusInternalServerError, "InternalServerError")
		return
	}
	req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	req.Header.Set("Authorization", r.Header.Get("Authorization"))
	response, err := s.client.Do(req)
	if err != nil {
		protocolError(w, http.StatusServiceUnavailable, "Unavailable")
		return
	}
	// The status code determines delivery; closing the response cannot undo it.
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		protocolError(w, http.StatusServiceUnavailable, "Unavailable")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

// NotifySpaceAvailable sends one broker-authenticated hint to the private daemon.
// Call it only after committing ref to the app's managed catalogue. The daemon
// checks that catalogue before enrolling the space; a hint cannot add an
// unmanaged space or grant access to its records.
//
// A nil error means the daemon accepted the hint, not that backfill is complete.
// On failure, keep the catalogue commit. The daemon's periodic catalogue checks
// recover missed hints. Server does not retry the request or follow redirects.
//
// The call honors ctx and applies a 12-second deadline, or an earlier deadline
// from ctx. Invalid references, transport failures, and non-2xx responses return
// an error without exposing the daemon's response body or credentials.
func (s *Server) NotifySpaceAvailable(ctx context.Context, ref syntax.SpaceRef) error {
	if _, err := syntax.ParseSpaceRef(ref.String()); err != nil {
		return errors.New("appserver: invalid space reference")
	}
	body, err := json.Marshal(struct {
		Space string `json:"space"`
	}{Space: ref.String()})
	if err != nil {
		return errors.New("appserver: encoding space availability failed")
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	target := s.syncURL
	target.Path = "/xrpc/network.bsky.spacesync.notifySpaceAvailable"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	if err != nil {
		return errors.New("appserver: creating space availability request failed")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.brokerSecret)
	response, err := s.client.Do(req)
	if err != nil {
		return errors.New("appserver: space availability request failed")
	}
	// The status code determines acceptance; closing the response cannot undo it.
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return errors.New("appserver: space availability request failed")
	}
	return nil
}
