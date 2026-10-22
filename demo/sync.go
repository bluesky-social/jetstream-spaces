package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

func (a *App) registerSync(mux *http.ServeMux) {
	mux.HandleFunc("GET /xrpc/network.bsky.spacesync.listManagedSpaces", a.syncCatalogue)
	mux.HandleFunc("POST /xrpc/network.bsky.spacesync.getAuthorization", a.syncAuthorization)
	mux.HandleFunc("POST /xrpc/com.atproto.space.notifyWrite", a.syncNotification)
	mux.HandleFunc("POST /xrpc/com.atproto.space.notifySpaceDeleted", a.syncNotification)
}

func syncError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code})
}

func syncJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func syncDecode(raw []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("expected one JSON object")
	}
	return nil
}

func syncBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || r.URL.RawQuery != "" {
		syncError(w, 400, "InvalidRequest")
		return nil, false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		syncError(w, 400, "InvalidRequest")
		return nil, false
	}
	return body, true
}

func syncBearer(r *http.Request) (string, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	parts := strings.Split(values[0], " ")
	returnValue := ""
	if len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
		returnValue = parts[1]
	}
	return returnValue, returnValue != ""
}

type catalogueCursor struct {
	Revision string `json:"r"`
	After    string `json:"a"`
}

func (a *App) syncCatalogue(w http.ResponseWriter, r *http.Request) {
	query, err := urlQueryStrict(r, "limit", "cursor")
	if err != nil {
		syncError(w, 400, "InvalidRequest")
		return
	}
	limit := 100
	if raw, ok := query["limit"]; ok {
		limit, err = strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > 1000 {
			syncError(w, 400, "InvalidRequest")
			return
		}
	}
	rows, err := a.store.DB.QueryContext(r.Context(), "SELECT space FROM spaces ORDER BY space COLLATE BINARY")
	if err != nil {
		syncError(w, 500, "InternalServerError")
		return
	}
	all := []string{}
	for rows.Next() {
		var ref string
		if err = rows.Scan(&ref); err != nil {
			break
		}
		all = append(all, ref)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		syncError(w, 500, "InternalServerError")
		return
	}
	hash := sha256.New()
	hash.Write([]byte(a.cfg.NotificationService))
	for _, ref := range all {
		hash.Write([]byte{0})
		hash.Write([]byte(ref))
	}
	revision := hex.EncodeToString(hash.Sum(nil))
	start := 0
	if raw, ok := query["cursor"]; ok {
		var cursor catalogueCursor
		decoded, decodeErr := base64.RawURLEncoding.DecodeString(raw)
		if decodeErr != nil || len(raw) > 8192 || syncDecode(decoded, &cursor) != nil || cursor.Revision != revision || cursor.After == "" {
			syncError(w, 400, "InvalidRequest")
			return
		}
		for start < len(all) && all[start] != cursor.After {
			start++
		}
		if start == len(all) {
			syncError(w, 400, "InvalidRequest")
			return
		}
		start++
		if start == len(all) {
			syncError(w, 400, "InvalidRequest")
			return
		}
	}
	end := min(start+limit, len(all))
	out := struct {
		Service  string   `json:"service"`
		Spaces   []string `json:"spaces"`
		Revision string   `json:"revision"`
		Cursor   string   `json:"cursor,omitempty"`
	}{Service: a.cfg.NotificationService, Spaces: all[start:end], Revision: revision}
	if end < len(all) {
		raw, _ := json.Marshal(catalogueCursor{Revision: revision, After: all[end-1]})
		out.Cursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	syncJSON(w, out)
}

func urlQueryStrict(r *http.Request, allowed ...string) (map[string]string, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(q))
	for name, values := range q {
		known := false
		for _, candidate := range allowed {
			if name == candidate {
				known = true
				break
			}
		}
		if !known || len(values) != 1 || values[0] == "" {
			return nil, errors.New("invalid query")
		}
		out[name] = values[0]
	}
	return out, nil
}

func syncSessionError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrNoGrant) || errors.Is(err, ErrNotSignedIn) || errors.Is(err, oauth.ErrGrantRevoked) {
		syncError(w, 400, "NoEligibleGrant")
		return
	}
	var networkError net.Error
	var endpointError *oauth.TokenEndpointError
	var apiError *atclient.APIError
	if errors.As(err, &networkError) || errors.As(err, &endpointError) || errors.As(err, &apiError) || errors.Is(err, context.DeadlineExceeded) {
		syncError(w, 503, "Unavailable")
		return
	}
	syncError(w, 500, "InternalServerError")
}

func (a *App) syncAuthorization(w http.ResponseWriter, r *http.Request) {
	secret, ok := syncBearer(r)
	provided, expected := sha256.Sum256([]byte(secret)), sha256.Sum256([]byte(a.brokerSecret))
	if !ok || a.brokerSecret == "" || subtle.ConstantTimeCompare(provided[:], expected[:]) != 1 {
		syncError(w, 401, "AuthenticationRequired")
		return
	}
	body, ok := syncBody(w, r, 16<<10)
	if !ok {
		return
	}
	var input struct {
		Space           string   `json:"space"`
		ExcludeGrantIDs []string `json:"excludeGrantIds,omitempty"`
	}
	if syncDecode(body, &input) != nil || len(input.ExcludeGrantIDs) > 8 {
		syncError(w, 400, "InvalidRequest")
		return
	}
	for _, id := range input.ExcludeGrantIDs {
		if len(id) > 256 {
			syncError(w, 400, "InvalidRequest")
			return
		}
	}
	ref, err := syntax.ParseSpaceRef(input.Space)
	if err != nil {
		syncError(w, 400, "InvalidRequest")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	var owner string
	err = a.store.DB.QueryRowContext(ctx, "SELECT owner FROM spaces WHERE space=?", input.Space).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		syncError(w, 400, "SpaceNotManaged")
		return
	}
	if err != nil {
		syncError(w, 500, "InternalServerError")
		return
	}
	if owner != ref.SpaceAuthority().String() {
		syncError(w, 500, "InternalServerError")
		return
	}
	session, grant, err := a.userSession(ctx, owner)
	if err != nil {
		syncSessionError(w, err)
		return
	}
	for _, excluded := range input.ExcludeGrantIDs {
		if excluded == grant.GrantID {
			syncError(w, 400, "NoEligibleGrant")
			return
		}
	}
	if len(grant.GrantID) == 0 || len(grant.GrantID) > 256 {
		syncError(w, 500, "InternalServerError")
		return
	}
	if !auth.ScopeAllowsSpaceRead(grant.Scopes, syntax.DID(owner), ref) {
		syncError(w, 400, "InsufficientScope")
		return
	}
	delegation, err := atproto.SpaceGetDelegationToken(ctx, session.APIClient(), input.Space)
	if err != nil {
		var apiError *atclient.APIError
		if errors.Is(err, oauth.ErrGrantRevoked) || errors.Is(err, ErrNoGrant) {
			syncError(w, 400, "NoEligibleGrant")
		} else if errors.As(err, &apiError) && apiError.Name == "InsufficientScope" {
			syncError(w, 400, "InsufficientScope")
		} else {
			syncError(w, 503, "Unavailable")
		}
		return
	}
	if delegation == nil || delegation.Token == "" || len(delegation.Token) > 8192 {
		syncError(w, 503, "Unavailable")
		return
	}
	// Logout, replacement consent, and local membership mutations take the write lock.
	// Keep it through response construction so no stale work can pass the final fence.
	a.policyMu.RLock()
	defer a.policyMu.RUnlock()
	current, err := a.store.CurrentGrant(ctx, owner)
	if errors.Is(err, ErrNoGrant) {
		syncError(w, 400, "NoEligibleGrant")
		return
	}
	if err != nil {
		syncError(w, 500, "InternalServerError")
		return
	}
	if current.GrantID != grant.GrantID || current.Version != grant.Version || current.SessionID != grant.SessionID {
		syncError(w, 400, "NoEligibleGrant")
		return
	}
	if !auth.ScopeAllowsSpaceRead(current.Scopes, syntax.DID(owner), ref) {
		syncError(w, 400, "InsufficientScope")
		return
	}
	var currentOwner string
	err = a.store.DB.QueryRowContext(ctx, "SELECT owner FROM spaces WHERE space=?", input.Space).Scan(&currentOwner)
	if errors.Is(err, sql.ErrNoRows) {
		syncError(w, 400, "SpaceNotManaged")
		return
	}
	if err != nil || currentOwner != owner {
		syncError(w, 500, "InternalServerError")
		return
	}
	// Refresh may narrow scope without taking policyMu. This must be the last
	// asynchronous operation before constructing the response.
	stillCurrent, err := a.store.GrantCurrent(ctx, grant)
	if err != nil {
		syncError(w, 500, "InternalServerError")
		return
	}
	if !stillCurrent {
		syncError(w, 400, "NoEligibleGrant")
		return
	}
	syncJSON(w, struct {
		Space           string `json:"space"`
		DelegationToken string `json:"delegationToken"`
		GrantID         string `json:"grantId"`
	}{input.Space, delegation.Token, grant.GrantID})
}

func (a *App) syncNotification(w http.ResponseWriter, r *http.Request) {
	body, ok := syncBody(w, r, 32<<10)
	if !ok {
		return
	}
	method := strings.TrimPrefix(r.URL.Path, "/xrpc/")
	var space string
	switch method {
	case "com.atproto.space.notifyWrite":
		var input atproto.SpaceNotifyWrite_Input
		if syncDecode(body, &input) != nil {
			syncError(w, 400, "InvalidRequest")
			return
		}
		if _, err := syntax.ParseDID(input.Repo); err != nil {
			syncError(w, 400, "InvalidRequest")
			return
		}
		if _, err := syntax.ParseTID(input.RepoRev); err != nil {
			syncError(w, 400, "InvalidRequest")
			return
		}
		for _, rev := range []*string{input.SpaceRev, input.PrevSpaceRev} {
			if rev != nil {
				if _, err := syntax.ParseTID(*rev); err != nil {
					syncError(w, 400, "InvalidRequest")
					return
				}
			}
		}
		if len(input.Hash) != sha256.Size {
			syncError(w, 400, "InvalidRequest")
			return
		}
		space = input.Space
	case "com.atproto.space.notifySpaceDeleted":
		var input atproto.SpaceNotifySpaceDeleted_Input
		if syncDecode(body, &input) != nil {
			syncError(w, 400, "InvalidRequest")
			return
		}
		space = input.Space
	default:
		syncError(w, 400, "InvalidRequest")
		return
	}
	ref, err := syntax.ParseSpaceRef(space)
	if err != nil {
		syncError(w, 400, "InvalidRequest")
		return
	}
	token, ok := syncBearer(r)
	if !ok {
		syncError(w, 401, "AuthenticationRequired")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	if method == "com.atproto.space.notifySpaceDeleted" {
		if err := a.dir.Purge(ctx, ref.SpaceAuthority().AtIdentifier()); err != nil {
			syncError(w, 503, "Unavailable")
			return
		}
	}
	validator := auth.ServiceAuthValidator{Audience: a.cfg.NotificationService, Dir: a.dir}
	if spaces.VerifyNotificationAuth(ctx, &validator, token, syntax.NSID(method), ref.SpaceAuthority()) != nil {
		syncError(w, 401, "AuthenticationRequired")
		return
	}
	var known int
	err = a.store.DB.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM spaces WHERE space=? UNION ALL SELECT 1 FROM sync_deleted_spaces WHERE space=?)", space, space).Scan(&known)
	if err != nil {
		syncError(w, 500, "InternalServerError")
		return
	}
	if known == 0 {
		syncError(w, 400, "SpaceNotFound")
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.cfg.SyncURL+"/xrpc/"+method, bytes.NewReader(body))
	if err != nil {
		syncError(w, 500, "InternalServerError")
		return
	}
	req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	req.Header.Set("Authorization", r.Header.Get("Authorization"))
	response, err := a.client.Do(req)
	if err != nil {
		syncError(w, 503, "Unavailable")
		return
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		syncError(w, 503, "Unavailable")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}
