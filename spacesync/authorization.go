package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/syntax"
	spacesyncapi "github.com/bluesky-social/space-sync/api/spacesync"
	"github.com/bluesky-social/space-sync/localnet"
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
func (e *AuthorizationError) Error() string { return "spacesync: authorization " + e.State }
func (e *AuthorizationError) Unwrap() error { return e.Err }

// ErrInvalidProviderResponse counts as one failed provider-response check.
var ErrInvalidProviderResponse = errors.New("spacesync: invalid provider response")

const authorizationRequestLimit = 16 << 10
const authorizationResponseLimit = 64 << 10

// NewHTTPAuthorizationSource constructs a local, non-redirecting broker client.
// All proof-value checks run in the worker, including for non-HTTP sources.
func NewHTTPAuthorizationSource(appURL *url.URL, brokerToken string) (AuthorizationSource, error) {
	if appURL == nil {
		return nil, errors.New("spacesync: app URL is required")
	}
	root, err := localnet.LocalRootURL(appURL.String())
	if err != nil {
		return nil, err
	}
	if brokerToken == "" || strings.ContainsAny(brokerToken, "\r\n") {
		return nil, errors.New("spacesync: invalid broker secret")
	}
	client := *catalogueHTTPClient
	client.Timeout = 15 * time.Second
	rpc := &authorizationRPC{root: *root, token: brokerToken, client: &client}
	return func(ctx context.Context, req AuthorizationRequest) (*Authorization, error) {
		if len(req.ExcludeGrantIDs) > 8 {
			return nil, &AuthorizationError{State: "providerInvalidResponse"}
		}
		for _, id := range req.ExcludeGrantIDs {
			if utf8.RuneCountInString(id) > 256 {
				return nil, &AuthorizationError{State: "providerInvalidResponse"}
			}
		}
		out, err := spacesyncapi.SpacesyncGetAuthorization(ctx, rpc, &spacesyncapi.SpacesyncGetAuthorization_Input{
			Space: req.Space.String(), ExcludeGrantIds: req.ExcludeGrantIDs,
		})
		if err != nil {
			return nil, err
		}
		authorization := &Authorization{Space: syntax.SpaceRef(out.Space), DelegationToken: out.DelegationToken, GrantID: out.GrantId}
		if out.ClientAttestation != nil {
			authorization.ClientAttestation = *out.ClientAttestation
		}
		return authorization, nil
	}, nil
}

type authorizationRPC struct {
	root   url.URL
	token  string
	client *http.Client
}

// LexDo keeps the generated contract while enforcing bounds and single-object JSON
// decoding that the general-purpose API client does not provide.
func (c *authorizationRPC) LexDo(ctx context.Context, method, encoding, endpoint string, params map[string]any, input, output any) error {
	if method != http.MethodPost || endpoint != "network.bsky.spacesync.getAuthorization" || len(params) != 0 {
		return &AuthorizationError{State: "providerInvalidResponse"}
	}
	body, err := json.Marshal(input)
	if err != nil || len(body) > authorizationRequestLimit {
		return &AuthorizationError{State: "providerInvalidResponse"}
	}
	u := c.root
	u.Path = "/xrpc/" + endpoint
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return &AuthorizationError{State: "providerUnavailable"}
	}
	req.Header.Set("Content-Type", encoding)
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Cache-Control", "no-store")
	resp, err := c.client.Do(req)
	if err != nil {
		// Neither transport errors nor arbitrary response text cross this boundary.
		return &AuthorizationError{State: "providerUnavailable", Err: ctx.Err()}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusUnauthorized {
		return &AuthorizationError{State: "brokerUnauthorized"}
	}
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return &AuthorizationError{State: "providerUnavailable"}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, authorizationResponseLimit+1))
	if err != nil {
		return &AuthorizationError{State: "providerUnavailable", Err: ctx.Err()}
	}
	if resp.StatusCode != http.StatusOK {
		state := "providerInvalidResponse"
		var failure atclient.ErrorBody
		if len(data) <= authorizationResponseLimit && json.Unmarshal(data, &failure) == nil && resp.StatusCode >= 400 && resp.StatusCode < 500 {
			switch failure.Name {
			case "NoEligibleGrant":
				state = "noEligibleGrant"
			case "InsufficientScope":
				state = "insufficientScope"
			case "SpaceNotManaged":
				state = "spaceNotManaged"
			}
		}
		return &AuthorizationError{State: state}
	}
	trimmed := bytes.TrimSpace(data)
	if len(data) > authorizationResponseLimit || len(trimmed) == 0 || trimmed[0] != '{' || json.Unmarshal(trimmed, output) != nil {
		return ErrInvalidProviderResponse
	}
	return nil
}
