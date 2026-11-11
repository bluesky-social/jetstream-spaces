package appclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/internal/appwire"
	"github.com/bluesky-social/space-sync/protocol"
)

const authorizationRequestLimit = 16 << 10
const authorizationResponseLimit = 64 << 10

func (s *Client) getAuthorization(ctx context.Context, raw json.RawMessage, respond func(any) error) error {
	var input protocol.GetAuthorizationParams
	invalid := &protocol.Error{Code: protocol.CodeInvalidRequest}
	if len(raw) > authorizationRequestLimit || appwire.Decode(raw, &input) != nil || len(input.ExcludeGrantIDs) > 8 {
		return invalid
	}
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(raw, &fields)
	if value, ok := fields["excludeGrantIds"]; ok {
		if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return invalid
		}
		var ids []json.RawMessage
		if json.Unmarshal(value, &ids) != nil {
			return invalid
		}
		for _, id := range ids {
			trimmed := bytes.TrimSpace(id)
			if len(trimmed) == 0 || trimmed[0] != '"' {
				return invalid
			}
		}
	}
	for _, id := range input.ExcludeGrantIDs {
		if !utf8.ValidString(id) || utf8.RuneCountInString(id) > 256 {
			return invalid
		}
	}
	ref, err := syntax.ParseSpaceRef(input.Space)
	if err != nil {
		return invalid
	}
	if !s.scope.Allows(ref) {
		return &protocol.Error{Code: protocol.CodeSpaceNotManaged}
	}
	// Authorize and its callback share this state on the same goroutine.
	active, called, responded := true, false, false
	var callbackErr error
	err = s.backend.Authorize(ctx, AuthorizationRequest{Space: ref, ExcludeGrantIDs: slices.Clone(input.ExcludeGrantIDs)}, func(value Authorization) error {
		if !active || called {
			return errors.New("appclient: authorization callback is no longer available")
		}
		called = true
		if value.DelegationToken == "" || len(value.DelegationToken) > 8192 || !utf8.ValidString(value.DelegationToken) {
			callbackErr = ErrUnavailable
			return callbackErr
		}
		if value.GrantID == "" || !utf8.ValidString(value.GrantID) || utf8.RuneCountInString(value.GrantID) > 256 || len(value.ClientAttestation) > 8192 || !utf8.ValidString(value.ClientAttestation) {
			callbackErr = errors.New("appclient: invalid authorization response")
			return callbackErr
		}
		if slices.Contains(input.ExcludeGrantIDs, value.GrantID) {
			callbackErr = ErrNoEligibleGrant
			return callbackErr
		}
		out := protocol.GetAuthorizationResult{Space: input.Space, DelegationToken: value.DelegationToken, GrantID: value.GrantID}
		if value.ClientAttestation != "" {
			out.ClientAttestation = &value.ClientAttestation
		}
		encoded, encodeErr := json.Marshal(out)
		if encodeErr != nil || len(encoded) > authorizationResponseLimit {
			callbackErr = errors.New("appclient: invalid authorization response")
			return callbackErr
		}
		// Serialization and transport write finish while the backend still holds
		// its policy guard. Never queue or defer this callback.
		callbackErr = respond(json.RawMessage(encoded))
		responded = true
		return callbackErr
	})
	active = false
	if responded {
		return callbackErr
	}
	if callbackErr != nil {
		err = callbackErr
	}
	code := protocol.CodeInternalServerError
	switch {
	case errors.Is(err, ErrSpaceNotManaged):
		code = protocol.CodeSpaceNotManaged
	case errors.Is(err, ErrNoEligibleGrant):
		code = protocol.CodeNoEligibleGrant
	case errors.Is(err, ErrInsufficientScope):
		code = protocol.CodeInsufficientScope
	case errors.Is(err, ErrUnavailable):
		code = protocol.CodeUnavailable
	}
	return &protocol.Error{Code: code}
}
