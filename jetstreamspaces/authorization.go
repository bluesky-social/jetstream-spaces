package jetstreamspaces

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/protocol"
)

// AuthorizationRequest describes one attempt to choose an eligible host-app grant.
type AuthorizationRequest struct {
	Space           syntax.SpaceRef
	ExcludeGrantIDs []string
}

// Authorization contains single-use proofs, never an OAuth session or client key.
type Authorization struct {
	Space             syntax.SpaceRef
	DelegationToken   string
	ClientAttestation string
	GrantID           string
}

// AuthorizationSource obtains fresh proofs for each credential exchange attempt.
type AuthorizationSource func(context.Context, AuthorizationRequest) (*Authorization, error)

// AuthorizationError reports a provider stop. State is a getStatus authorization value.
type AuthorizationError struct {
	State string
	Err   error
}

// Error deliberately excludes upstream messages, which can contain credentials.
func (e *AuthorizationError) Error() string { return "jetstreamspaces: authorization " + e.State }
func (e *AuthorizationError) Unwrap() error { return e.Err }

// ErrInvalidProviderResponse counts as one failed provider-response check.
var ErrInvalidProviderResponse = errors.New("jetstreamspaces: invalid provider response")

const authorizationResponseLimit = 64 << 10

// NewAuthorizationSource requests fresh proofs over the connected app channel.
// The worker checks the proof values before every credential exchange.
func NewAuthorizationSource(app appCaller) AuthorizationSource {
	return func(ctx context.Context, req AuthorizationRequest) (*Authorization, error) {
		if len(req.ExcludeGrantIDs) > 8 {
			return nil, &AuthorizationError{State: "providerInvalidResponse"}
		}
		for _, id := range req.ExcludeGrantIDs {
			if !utf8.ValidString(id) || utf8.RuneCountInString(id) > 256 {
				return nil, &AuthorizationError{State: "providerInvalidResponse"}
			}
		}
		var body json.RawMessage
		err := app.Call(ctx, protocol.MethodGetAuthorization, protocol.GetAuthorizationParams{
			Space: req.Space.String(), ExcludeGrantIDs: req.ExcludeGrantIDs,
		}, &body)
		if err != nil {
			var failure *protocol.Error
			if errors.As(err, &failure) {
				state := "providerInvalidResponse"
				switch failure.Code {
				case protocol.CodeUnavailable, protocol.CodeInternalServerError:
					state = "providerUnavailable"
				case protocol.CodeNoEligibleGrant:
					state = "noEligibleGrant"
				case protocol.CodeInsufficientScope:
					state = "insufficientScope"
				case protocol.CodeSpaceNotManaged:
					state = "spaceNotManaged"
				}
				return nil, &AuthorizationError{State: state}
			}
			var malformed *json.UnmarshalTypeError
			var syntaxError *json.SyntaxError
			if errors.As(err, &malformed) || errors.As(err, &syntaxError) || errors.Is(err, ErrInvalidProviderResponse) {
				return nil, ErrInvalidProviderResponse
			}
			return nil, &AuthorizationError{State: "providerUnavailable", Err: ctx.Err()}
		}
		var out protocol.GetAuthorizationResult
		trimmed := bytes.TrimSpace(body)
		if len(body) > authorizationResponseLimit || len(trimmed) == 0 || trimmed[0] != '{' || json.Unmarshal(trimmed, &out) != nil {
			return nil, ErrInvalidProviderResponse
		}
		authorization := &Authorization{Space: syntax.SpaceRef(out.Space), DelegationToken: out.DelegationToken, GrantID: out.GrantID}
		if out.ClientAttestation != nil {
			authorization.ClientAttestation = *out.ClientAttestation
		}
		return authorization, nil
	}
}
