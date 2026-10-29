package main

import (
	"context"
	"database/sql"
	"errors"
	"net"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/appclient"
)

type syncBackend struct {
	*Store
	app *App
}

func (b syncBackend) Authorize(ctx context.Context, input appclient.AuthorizationRequest, respond func(appclient.Authorization) error) error {
	return b.app.authorizeSync(ctx, input, respond)
}

func (a *App) newAppClient() (*appclient.Client, error) {
	return appclient.New(appclient.Config{
		SyncURL:      a.cfg.SyncAppURL,
		BrokerSecret: a.brokerSecret, Backend: syncBackend{Store: a.store, app: a},
	})
}

func (s *Store) ListManagedSpaces(ctx context.Context) ([]syntax.SpaceRef, error) {
	rows, err := s.DB.QueryContext(ctx, "SELECT space FROM spaces WHERE NOT EXISTS(SELECT 1 FROM sync_deleted_spaces WHERE space=spaces.space)")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }() // Iteration errors are reported by rows.Err.
	var spaces []syntax.SpaceRef
	for rows.Next() {
		var space string
		if err := rows.Scan(&space); err != nil {
			return nil, err
		}
		spaces = append(spaces, syntax.SpaceRef(space))
	}
	return spaces, rows.Err()
}

func syncGrantError(err error) error {
	if errors.Is(err, ErrNoGrant) || errors.Is(err, ErrNotSignedIn) || errors.Is(err, oauth.ErrGrantRevoked) {
		return appclient.ErrNoEligibleGrant
	}
	var networkError net.Error
	var endpointError *oauth.TokenEndpointError
	var apiError *atclient.APIError
	if errors.As(err, &networkError) || errors.As(err, &endpointError) || errors.As(err, &apiError) || errors.Is(err, context.DeadlineExceeded) {
		return appclient.ErrUnavailable
	}
	return err
}

func (a *App) authorizeSync(ctx context.Context, input appclient.AuthorizationRequest, respond func(appclient.Authorization) error) error {
	ref, err := syntax.ParseSpaceRef(input.Space.String())
	if err != nil || ref.String() != "at://"+ref.SpaceAuthority().String()+"/space/"+a.cfg.SpaceType+"/self" {
		return appclient.ErrSpaceNotManaged
	}
	var owner string
	err = a.store.DB.QueryRowContext(ctx, "SELECT owner FROM spaces WHERE space=? AND NOT EXISTS(SELECT 1 FROM sync_deleted_spaces WHERE space=spaces.space)", input.Space.String()).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return appclient.ErrSpaceNotManaged
	}
	if err != nil {
		return err
	}
	if owner != input.Space.SpaceAuthority().String() {
		return errors.New("managed space has a different owner")
	}
	session, grant, err := a.userSession(ctx, owner)
	if err != nil {
		return syncGrantError(err)
	}
	for _, excluded := range input.ExcludeGrantIDs {
		if excluded == grant.GrantID {
			return appclient.ErrNoEligibleGrant
		}
	}
	if len(grant.GrantID) == 0 || len(grant.GrantID) > 256 {
		return errors.New("invalid saved grant ID")
	}
	if !auth.ScopeAllowsSpaceRead(grant.Scopes, syntax.DID(owner), input.Space) {
		return appclient.ErrInsufficientScope
	}
	delegation, err := atproto.SpaceGetDelegationToken(ctx, session.APIClient(), input.Space.String())
	if err != nil {
		var apiError *atclient.APIError
		if errors.Is(err, oauth.ErrGrantRevoked) || errors.Is(err, ErrNoGrant) {
			return appclient.ErrNoEligibleGrant
		}
		if errors.As(err, &apiError) && apiError.Name == "InsufficientScope" {
			return appclient.ErrInsufficientScope
		}
		return appclient.ErrUnavailable
	}
	if delegation == nil || delegation.Token == "" || len(delegation.Token) > 8192 {
		return appclient.ErrUnavailable
	}
	// Keep the policy guard through the response, not just proof acquisition.
	a.policyMu.RLock()
	defer a.policyMu.RUnlock()
	current, err := a.store.CurrentGrant(ctx, owner)
	if errors.Is(err, ErrNoGrant) {
		return appclient.ErrNoEligibleGrant
	}
	if err != nil {
		return err
	}
	if current.GrantID != grant.GrantID || current.Version != grant.Version || current.SessionID != grant.SessionID {
		return appclient.ErrNoEligibleGrant
	}
	if !auth.ScopeAllowsSpaceRead(current.Scopes, syntax.DID(owner), input.Space) {
		return appclient.ErrInsufficientScope
	}
	var currentOwner string
	err = a.store.DB.QueryRowContext(ctx, "SELECT owner FROM spaces WHERE space=? AND NOT EXISTS(SELECT 1 FROM sync_deleted_spaces WHERE space=spaces.space)", input.Space.String()).Scan(&currentOwner)
	if errors.Is(err, sql.ErrNoRows) {
		return appclient.ErrSpaceNotManaged
	}
	if err != nil {
		return err
	}
	if currentOwner != owner {
		return errors.New("managed space owner changed")
	}
	var clientAttestation string
	if a.oauth.Config.IsConfidential() {
		clientAttestation, err = a.oauth.Config.NewClientAttestation(input.Space.SpaceAuthority())
		if err != nil {
			return err
		}
		if clientAttestation == "" {
			return errors.New("empty client attestation")
		}
	}
	// Refresh can narrow scope without policyMu. Keep this as the final
	// asynchronous operation before responding under the policy guard.
	stillCurrent, err := a.store.GrantCurrent(ctx, grant)
	if err != nil {
		return err
	}
	if !stillCurrent {
		return appclient.ErrNoEligibleGrant
	}
	return respond(appclient.Authorization{
		DelegationToken: delegation.Token, GrantID: grant.GrantID,
		ClientAttestation: clientAttestation,
	})
}

var _ appclient.Backend = syncBackend{}
