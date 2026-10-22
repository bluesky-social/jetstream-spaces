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
	"time"

	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

// These local wire types follow bluesky-social/atproto PR #5187 at
// 232b2cdcec7a54a92d6e3c6461d07775d611d1ad, lexicons/com/atproto/{simplespace,space}.
// The pinned SDK does not generate these draft APIs.
const memberListPolicy = "com.atproto.simplespace.defs#memberListPolicy"
const openAppPolicy = "com.atproto.simplespace.defs#open"

var errSpaceDeleted = errors.New("this account's demo space was permanently deleted")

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

type textRecord struct {
	Type      string `json:"$type"`
	Text      string `json:"text"`
	CreatedAt string `json:"createdAt"`
}

type createPostInput struct {
	Space      string     `json:"space"`
	Repo       string     `json:"repo"`
	Collection string     `json:"collection"`
	Record     textRecord `json:"record"`
}

func initWebStore(ctx context.Context, store *Store) error {
	_, err := store.DB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS reader_denials (
		space TEXT NOT NULL, did TEXT NOT NULL, PRIMARY KEY(space,did))`)
	return err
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

func memberCanRead(members []SpaceMember, did string) bool {
	for _, member := range members {
		if member.DID == did {
			return member.Read
		}
	}
	return false
}

func (a *App) readerDenied(ctx context.Context, space, did string) (bool, error) {
	var denied bool
	err := a.store.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM reader_denials WHERE space=? AND did=?)`, space, did).Scan(&denied)
	return denied, err
}

// Callers hold policyMu while checking the authority's current member list.
func (a *App) confirmSpaceReader(ctx context.Context, api *atclient.APIClient, space ManagedSpace, did string) (bool, error) {
	denied, err := a.readerDenied(ctx, space.Space, did)
	if err != nil || denied {
		return false, err
	}
	members, err := nativeMembers(ctx, api, space.Space)
	if err != nil {
		return false, err
	}
	return memberCanRead(members, did), nil
}

// canRead does not acquire policyMu: the caller holds it until the protected
// response is completely written, including during all remote membership checks.
func (a *App) canRead(ctx context.Context, viewer *Viewer, space ManagedSpace) (bool, error) {
	session, grant, err := a.userSession(ctx, space.Owner)
	if err != nil {
		return false, err
	}
	api := session.APIClient()
	api.Client = a.client
	allowed, err := a.confirmSpaceReader(ctx, api, space, viewer.DID)
	if err != nil {
		return false, err
	}
	current, err := a.store.GrantCurrent(ctx, grant)
	if err != nil || !current {
		return false, err
	}
	return allowed, nil
}

// changeReader must run under policyMu's write lock. Commit the deny before
// contacting the PDS. Timeouts, remote failures, and local commit failures leave
// the deny intact. Only an explicit, confirmed add can clear it.
func (a *App) changeReader(ctx context.Context, api *atclient.APIClient, space ManagedSpace, did string, add bool) error {
	if did == space.Owner {
		return errors.New("the owner cannot be removed or made a reader")
	}
	if _, err := a.store.DB.ExecContext(ctx, `INSERT OR IGNORE INTO reader_denials(space,did) VALUES(?,?)`, space.Space, did); err != nil {
		return err
	}
	if !add {
		return nativeRPC(ctx, api, "com.atproto.simplespace.removeMember", nil, removeMemberInput{Space: space.Space, DID: did}, nil)
	}
	if err := nativeRPC(ctx, api, "com.atproto.simplespace.putMember", nil, putMemberInput{Space: space.Space, DID: did, Read: true, Write: false}, nil); err != nil {
		return err
	}
	members, err := nativeMembers(ctx, api, space.Space)
	if err != nil {
		return err
	}
	confirmed := false
	for _, member := range members {
		if member.DID != space.Owner && member.Write {
			return errors.New("only the owner can write in this demo")
		}
		if member.DID == did {
			confirmed = member.Read && !member.Write
		}
	}
	if !confirmed {
		return errors.New("the space host did not confirm reader access")
	}
	_, err = a.store.DB.ExecContext(ctx, `DELETE FROM reader_denials WHERE space=? AND did=?`, space.Space, did)
	return err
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
		if member.DID != viewer.DID && member.Write {
			return errors.New("the existing space permits another writer")
		}
	}
	if err := nativeRPC(ctx, api, "com.atproto.simplespace.putMember", nil, putMemberInput{Space: expected, DID: viewer.DID, Read: true, Write: true}, nil); err != nil {
		return err
	}
	_, err = a.store.DB.ExecContext(ctx, `INSERT INTO spaces(space,owner,handle,created_at) VALUES(?,?,?,?) ON CONFLICT(owner) DO UPDATE SET handle=excluded.handle WHERE spaces.space=excluded.space`, expected, viewer.DID, viewer.Handle, time.Now().UTC().Format(time.RFC3339Nano))
	if err != nil {
		return err
	}
	a.notifySpaceAvailable(ctx, expected)
	return nil
}

// ensureOwnSpace creates the account's demo space when it does not exist yet.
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
	api.Client = a.client
	if err := a.createOwnSpace(ctx, api, &Viewer{DID: did, Handle: handle}); err != nil {
		if errors.Is(err, errSpaceDeleted) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (a *App) notifySpaceAvailable(ctx context.Context, space string) {
	data, err := json.Marshal(struct {
		Space string `json:"space"`
	}{Space: space})
	if err != nil {
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.cfg.SyncURL+"/xrpc/network.bsky.spacesync.notifySpaceAvailable", bytes.NewReader(data))
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "Bearer "+a.brokerSecret)
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err == nil {
		resp.Body.Close()
	}
}

func isMissingSpace(err error) bool { return errors.Is(err, sql.ErrNoRows) }
