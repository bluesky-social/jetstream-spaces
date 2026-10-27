package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

// These local wire types follow bluesky-social/atproto PR #5187 at
// 232b2cdcec7a54a92d6e3c6461d07775d611d1ad, lexicons/com/atproto/{simplespace,space}.
// The pinned SDK does not generate these draft APIs.
const memberListPolicy = "com.atproto.simplespace.defs#memberListPolicy"
const openAppPolicy = "com.atproto.simplespace.defs#open"

var errSpaceDeleted = errors.New("this account's scratchpad space was permanently deleted")

type spacePolicy struct {
	Type string `json:"$type"`
}

type createSpaceInput struct {
	SpaceType   string      `json:"spaceType"`
	Skey        string      `json:"skey"`
	ReadPolicy  spacePolicy `json:"readPolicy"`
	WritePolicy spacePolicy `json:"writePolicy"`
	AppAccess   spacePolicy `json:"appAccess"`
}

type nativeSpace struct {
	URI         string      `json:"uri"`
	ReadPolicy  spacePolicy `json:"readPolicy"`
	WritePolicy spacePolicy `json:"writePolicy"`
	AppAccess   spacePolicy `json:"appAccess"`
}

type SpaceMember struct {
	DID   string
	Read  bool
	Write bool
}

type putMemberInput struct {
	Space string `json:"space"`
	DID   string `json:"did"`
	Read  bool   `json:"read"`
	Write bool   `json:"write"`
}

type removeMemberInput struct {
	Space string `json:"space"`
	DID   string `json:"did"`
}

// nativeRPC preserves the OAuth SDK's authenticated transport, while bounding
// draft API responses. It never retries a mutation after an uncertain outcome.
func nativeRPC(ctx context.Context, api *atclient.APIClient, endpoint string, params url.Values, input, output any) error {
	var body io.Reader
	method := http.MethodGet
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
		method = http.MethodPost
	}
	req := atclient.NewAPIRequest(method, syntax.NSID(endpoint), body)
	req.QueryParams = params
	req.Headers.Set("Accept", "application/json")
	if input != nil {
		req.Headers.Set("Content-Type", "application/json")
	}
	resp, err := api.Do(ctx, req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil {
		return err
	}
	if len(data) > 1<<20 {
		return errors.New("space host response is too large")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var failure atclient.ErrorBody
		_ = json.Unmarshal(data, &failure)
		return &atclient.APIError{StatusCode: resp.StatusCode, Name: failure.Name}
	}
	if output == nil {
		return nil
	}
	if err := json.Unmarshal(data, output); err != nil {
		return fmt.Errorf("invalid space host response: %w", err)
	}
	return nil
}

func nativeMembers(ctx context.Context, api *atclient.APIClient, space string) ([]SpaceMember, error) {
	var members []SpaceMember
	seenDIDs := make(map[string]bool)
	seenCursors := make(map[string]bool)
	cursor := ""
	for range 1000 {
		params := url.Values{"space": {space}, "limit": {"1000"}}
		if cursor != "" {
			params.Set("cursor", cursor)
		}
		var result struct {
			Cursor  string `json:"cursor"`
			Members *[]struct {
				DID   string `json:"did"`
				Read  *bool  `json:"read"`
				Write *bool  `json:"write"`
			} `json:"members"`
		}
		if err := nativeRPC(ctx, api, "com.atproto.simplespace.listMembers", params, nil, &result); err != nil {
			return nil, err
		}
		if result.Members == nil || len(*result.Members) > 1000 {
			return nil, errors.New("invalid space member list")
		}
		for _, member := range *result.Members {
			if _, err := syntax.ParseDID(member.DID); err != nil || member.Read == nil || member.Write == nil || seenDIDs[member.DID] {
				return nil, errors.New("invalid space member entry")
			}
			seenDIDs[member.DID] = true
			members = append(members, SpaceMember{DID: member.DID, Read: *member.Read, Write: *member.Write})
		}
		if result.Cursor == "" {
			return members, nil
		}
		if len(result.Cursor) > 8192 || seenCursors[result.Cursor] {
			return nil, errors.New("invalid space member cursor")
		}
		seenCursors[result.Cursor] = true
		cursor = result.Cursor
	}
	return nil, errors.New("space member list exceeds the page limit")
}

func (a *App) ownSpace(ctx context.Context, did string) (ManagedSpace, error) {
	var space ManagedSpace
	err := a.store.DB.QueryRowContext(ctx, `SELECT space,owner,handle FROM spaces WHERE owner=?`, did).Scan(&space.Space, &space.Owner, &space.Handle)
	return space, err
}

func (a *App) ownSpaceDeleted(ctx context.Context, did string) (bool, error) {
	space := "at://" + did + "/space/" + a.cfg.SpaceType + "/self"
	var deleted bool
	err := a.store.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sync_deleted_spaces WHERE space=?)`, space).Scan(&deleted)
	return deleted, err
}

func (a *App) createOwnSpace(ctx context.Context, api *atclient.APIClient, viewer *Viewer) error {
	if viewer == nil {
		return ErrNotSignedIn
	}
	if _, err := syntax.ParseDID(viewer.DID); err != nil {
		return err
	}
	expected := "at://" + viewer.DID + "/space/" + a.cfg.SpaceType + "/self"
	deleted, err := a.ownSpaceDeleted(ctx, viewer.DID)
	if err != nil {
		return err
	}
	if deleted {
		return errSpaceDeleted
	}
	var result struct {
		URI string `json:"uri"`
	}
	input := createSpaceInput{SpaceType: a.cfg.SpaceType, Skey: "self", ReadPolicy: spacePolicy{Type: memberListPolicy}, WritePolicy: spacePolicy{Type: memberListPolicy}, AppAccess: spacePolicy{Type: openAppPolicy}}
	err = nativeRPC(ctx, api, "com.atproto.simplespace.createSpace", nil, input, &result)
	if err != nil {
		var apiErr *atclient.APIError
		if !errors.As(err, &apiErr) || apiErr.Name != "SpaceAlreadyExists" {
			return err
		}
	} else if result.URI != expected {
		return errors.New("space host returned a different space")
	}
	// This also makes retries after uncertain creation safe. Never adopt a space
	// with a public policy or another writer.
	var existing nativeSpace
	if err := nativeRPC(ctx, api, "com.atproto.simplespace.getSpace", url.Values{"space": {expected}}, nil, &existing); err != nil {
		return err
	}
	if existing.URI != expected || existing.ReadPolicy.Type != memberListPolicy || existing.WritePolicy.Type != memberListPolicy || existing.AppAccess.Type != openAppPolicy {
		return errors.New("the existing space does not use this demo's private member policy")
	}
	members, err := nativeMembers(ctx, api, expected)
	if err != nil {
		return err
	}
	for _, member := range members {
		if member.DID != viewer.DID && (member.Read || member.Write) {
			return errors.New("the existing space permits another reader or writer")
		}
	}
	if err := nativeRPC(ctx, api, "com.atproto.simplespace.putMember", nil, putMemberInput{Space: expected, DID: viewer.DID, Read: true, Write: true}, nil); err != nil {
		return err
	}
	members, err = nativeMembers(ctx, api, expected)
	if err != nil {
		return err
	}
	ownerConfirmed := false
	for _, member := range members {
		if member.DID != viewer.DID && (member.Read || member.Write) {
			return errors.New("space permits another reader or writer")
		}
		if member.DID == viewer.DID {
			ownerConfirmed = member.Read && member.Write
		}
	}
	if !ownerConfirmed {
		return errors.New("space host did not confirm owner membership")
	}
	err = a.store.registerSpace(ctx, ManagedSpace{Space: expected, Owner: viewer.DID, Handle: viewer.Handle})
	if err != nil {
		return err
	}
	_ = a.syncServer.NotifySpaceAvailable(ctx, syntax.SpaceRef(expected))
	return nil
}

// ensureOwnSpace creates the account's scratchpad space when it does not exist yet.
// Login still succeeds if creation cannot be confirmed; the timeline keeps the
// manual create action as a fallback. A permanently deleted space is never
// recreated.
func (a *App) ensureOwnSpace(ctx context.Context, did, handle string) (bool, error) {
	if _, err := a.ownSpace(ctx, did); err == nil {
		return false, nil
	} else if !isMissingSpace(err) {
		return false, err
	}
	deleted, err := a.ownSpaceDeleted(ctx, did)
	if err != nil {
		return false, err
	}
	if deleted {
		return false, nil
	}
	session, _, err := a.userSession(ctx, did)
	if err != nil {
		return false, err
	}
	api := session.APIClient()
	if err := a.createOwnSpace(ctx, api, &Viewer{DID: did, Handle: handle}); err != nil {
		if errors.Is(err, errSpaceDeleted) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func isMissingSpace(err error) bool { return errors.Is(err, sql.ErrNoRows) }
