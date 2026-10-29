package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

const authRequestLifetime = 10 * time.Minute
const browserSessionLifetime = 30 * 24 * time.Hour

type authContextKey uint8

const (
	authBrowserKey authContextKey = iota
	authConsentKey
	authGrantKey
	authInitiatorKey
)

type consentContext struct {
	state, browserHash, pdsURL string
	cookieHash, csrf           string
}

func randomAuthToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b[:]), nil
}

func authTokenHash(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

func validAuthToken(token string) bool {
	b, err := base64.RawURLEncoding.DecodeString(token)
	return err == nil && len(b) == 32 && len(token) == 43
}

func canonicalScopes(scopes []string) []string {
	out := make([]string, 0, len(scopes))
	for _, scope := range scopes {
		if scope = strings.TrimSpace(scope); scope != "" {
			out = append(out, scope)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func withGrant(ctx context.Context, grant Grant) context.Context {
	return context.WithValue(ctx, authGrantKey, grant)
}

func initAuthStore(ctx context.Context, s *Store) error {
	_, err := s.DB.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS oauth_requests (
 state TEXT PRIMARY KEY, data BLOB NOT NULL, browser_hash TEXT NOT NULL,
	 expires_at INTEGER NOT NULL, claimed INTEGER NOT NULL DEFAULT 0,
	 initiator_did TEXT NOT NULL DEFAULT '', initiator_session TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS oauth_requests_expiry ON oauth_requests(expires_at);
CREATE TABLE IF NOT EXISTS oauth_grants (
 did TEXT PRIMARY KEY, session_id TEXT NOT NULL UNIQUE,
 grant_id TEXT NOT NULL UNIQUE, version INTEGER NOT NULL CHECK(version>0),
 scopes BLOB NOT NULL, data BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS oauth_browsers (
 token_hash TEXT PRIMARY KEY, did TEXT NOT NULL, session_id TEXT NOT NULL,
 csrf TEXT NOT NULL, handle TEXT NOT NULL, expires_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS oauth_browsers_account ON oauth_browsers(did,session_id);
CREATE INDEX IF NOT EXISTS oauth_browsers_expiry ON oauth_browsers(expires_at);`)
	return err
}

var _ oauth.ClientAuthStore = (*Store)(nil)

func (s *Store) CurrentGrant(ctx context.Context, did string) (Grant, error) {
	var g Grant
	var scopes []byte
	err := s.DB.QueryRowContext(ctx, `SELECT did,session_id,grant_id,version,scopes FROM oauth_grants WHERE did=?`, did).
		Scan(&g.DID, &g.SessionID, &g.GrantID, &g.Version, &scopes)
	if errors.Is(err, sql.ErrNoRows) {
		return Grant{}, ErrNoGrant
	}
	if err != nil {
		return Grant{}, err
	}
	if err := json.Unmarshal(scopes, &g.Scopes); err != nil {
		return Grant{}, fmt.Errorf("read saved grant scopes: %w", err)
	}
	return g, nil
}

func (s *Store) GrantCurrent(ctx context.Context, g Grant) (bool, error) {
	var current bool
	err := s.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM oauth_grants WHERE did=? AND session_id=? AND grant_id=? AND version=?)`,
		g.DID, g.SessionID, g.GrantID, g.Version).Scan(&current)
	return current, err
}

func (s *Store) GetSession(ctx context.Context, did syntax.DID, sessionID string) (*oauth.ClientSessionData, error) {
	var data []byte
	query := `SELECT data FROM oauth_grants WHERE did=? AND session_id=?`
	args := []any{did.String(), sessionID}
	if g, ok := ctx.Value(authGrantKey).(Grant); ok {
		if g.DID != did.String() || g.SessionID != sessionID {
			return nil, ErrNoGrant
		}
		query += ` AND grant_id=? AND version=?`
		args = append(args, g.GrantID, g.Version)
	}
	err := s.DB.QueryRowContext(ctx, query, args...).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNoGrant
	}
	if err != nil {
		return nil, err
	}
	var sd oauth.ClientSessionData
	if err := json.Unmarshal(data, &sd); err != nil {
		return nil, fmt.Errorf("read saved OAuth session: %w", err)
	}
	if sd.AccountDID != did || sd.SessionID != sessionID {
		return nil, errors.New("saved OAuth session does not match its account")
	}
	return &sd, nil
}

// Only a claimed, browser-bound callback may create consent. The SDK serializes
// later refresh and nonce saves; they may update only that same saved session.
func (s *Store) SaveSession(ctx context.Context, sd oauth.ClientSessionData) error {
	if consent, ok := ctx.Value(authConsentKey).(consentContext); ok {
		return s.saveConsent(ctx, sd, consent)
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	var grantID string
	var version int64
	var oldScopes, oldData []byte
	err = tx.QueryRowContext(ctx, `SELECT grant_id,version,scopes,data FROM oauth_grants WHERE did=? AND session_id=?`,
		sd.AccountDID.String(), sd.SessionID).Scan(&grantID, &version, &oldScopes, &oldData)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNoGrant
	}
	if err != nil {
		return err
	}
	if expected, ok := ctx.Value(authGrantKey).(Grant); ok &&
		(expected.DID != sd.AccountDID.String() || expected.SessionID != sd.SessionID || expected.GrantID != grantID || expected.Version != version) {
		return ErrNoGrant
	}
	// A refresh can rotate tokens and scopes, but cannot change the account,
	// resource server, authorization server, or signing key of this consent.
	var old oauth.ClientSessionData
	if err := json.Unmarshal(oldData, &old); err != nil {
		return err
	}
	if sd.AccountDID != old.AccountDID || sd.SessionID != old.SessionID ||
		sd.HostURL != old.HostURL || sd.AuthServerURL != old.AuthServerURL ||
		sd.AuthServerTokenEndpoint != old.AuthServerTokenEndpoint || sd.AuthServerRevocationEndpoint != old.AuthServerRevocationEndpoint ||
		sd.DPoPPrivateKeyMultibase != old.DPoPPrivateKeyMultibase {
		return errors.New("OAuth refresh changed the saved session identity")
	}
	var previous []string
	if err := json.Unmarshal(oldScopes, &previous); err != nil {
		return err
	}
	sd.Scopes = canonicalScopes(sd.Scopes)
	nextVersion := version
	if !slices.Equal(canonicalScopes(previous), sd.Scopes) {
		nextVersion++
	}
	data, err := json.Marshal(sd)
	if err != nil {
		return err
	}
	scopes, err := json.Marshal(sd.Scopes)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE oauth_grants SET data=?,scopes=?,version=? WHERE did=? AND session_id=? AND grant_id=? AND version=?`,
		data, scopes, nextVersion, sd.AccountDID.String(), sd.SessionID, grantID, version)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		if err != nil {
			return err
		}
		return ErrNoGrant
	}
	return tx.Commit()
}

func (s *Store) saveConsent(ctx context.Context, sd oauth.ClientSessionData, consent consentContext) error {
	if sd.SessionID != consent.state || sd.AccountDID == "" || !samePDS(sd.HostURL, consent.pdsURL) ||
		consent.cookieHash == "" || consent.csrf == "" {
		return errors.New("OAuth consent does not match this sign-in request")
	}
	grantID, err := randomAuthToken()
	if err != nil {
		return err
	}
	sd.Scopes = canonicalScopes(sd.Scopes)
	data, err := json.Marshal(sd)
	if err != nil {
		return err
	}
	scopes, err := json.Marshal(sd.Scopes)
	if err != nil {
		return err
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	result, err := tx.ExecContext(ctx, `DELETE FROM oauth_requests WHERE state=? AND browser_hash=? AND claimed=1 AND expires_at>?
	AND (initiator_did='' OR EXISTS(SELECT 1 FROM oauth_grants g WHERE g.did=oauth_requests.initiator_did AND g.session_id=oauth_requests.initiator_session))`,
		consent.state, consent.browserHash, time.Now().Unix())
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		if err != nil {
			return err
		}
		return errors.New("sign-in request expired or was already used")
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO oauth_grants(did,session_id,grant_id,version,scopes,data) VALUES(?,?,?,1,?,?)
ON CONFLICT(did) DO UPDATE SET session_id=excluded.session_id,grant_id=excluded.grant_id,version=1,scopes=excluded.scopes,data=excluded.data`,
		sd.AccountDID.String(), sd.SessionID, grantID, scopes, data); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM oauth_browsers WHERE did=?`, sd.AccountDID.String()); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO oauth_browsers(token_hash,did,session_id,csrf,handle,expires_at) VALUES(?,?,?,?,?,?)`,
		consent.cookieHash, sd.AccountDID.String(), sd.SessionID, consent.csrf, sd.AccountDID.String(), time.Now().Add(browserSessionLifetime).Unix()); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) DeleteSession(ctx context.Context, did syntax.DID, sessionID string) error {
	g, bound := ctx.Value(authGrantKey).(Grant)
	if bound && (g.DID != did.String() || g.SessionID != sessionID) {
		return ErrNoGrant
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	query := `DELETE FROM oauth_grants WHERE did=? AND session_id=?`
	args := []any{did.String(), sessionID}
	if bound {
		query += ` AND grant_id=? AND version=?`
		args = append(args, g.GrantID, g.Version)
	}
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	if bound {
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			if err != nil {
				return err
			}
			return ErrNoGrant
		}
	}
	// SDK logout also calls this after local-first browser logout. Deleting an
	// already ended session is harmless and must not touch its replacement.
	if _, err := tx.ExecContext(ctx, `DELETE FROM oauth_browsers WHERE did=? AND session_id=?`, did.String(), sessionID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) SaveAuthRequestInfo(ctx context.Context, info oauth.AuthRequestData) error {
	browserHash, ok := ctx.Value(authBrowserKey).(string)
	if !ok || browserHash == "" || info.State == "" {
		return errors.New("sign-in request is not bound to a browser")
	}
	data, err := json.Marshal(info)
	if err != nil {
		return err
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	now := time.Now().Unix()
	initiator, authenticated := ctx.Value(authInitiatorKey).(Viewer)
	if authenticated {
		var current bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM oauth_grants WHERE did=? AND session_id=?)`, initiator.DID, initiator.SessionID).Scan(&current); err != nil {
			return err
		}
		if !current {
			return ErrNotSignedIn
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM oauth_requests WHERE expires_at<=?`, now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM oauth_browsers WHERE expires_at<=?`, now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO oauth_requests(state,data,browser_hash,expires_at,initiator_did,initiator_session) VALUES(?,?,?,?,?,?)`,
		info.State, data, browserHash, time.Now().Add(authRequestLifetime).Unix(), initiator.DID, initiator.SessionID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) claimAuthRequest(ctx context.Context, state, browserHash string) error {
	var savedHash string
	err := s.DB.QueryRowContext(ctx, `SELECT browser_hash FROM oauth_requests WHERE state=? AND expires_at>? AND claimed=0
	AND (initiator_did='' OR EXISTS(SELECT 1 FROM oauth_grants g WHERE g.did=oauth_requests.initiator_did AND g.session_id=oauth_requests.initiator_session))`,
		state, time.Now().Unix()).Scan(&savedHash)
	if err != nil {
		return err
	}
	if subtle.ConstantTimeCompare([]byte(savedHash), []byte(browserHash)) != 1 {
		return errors.New("sign-in request belongs to another browser")
	}
	result, err := s.DB.ExecContext(ctx, `UPDATE oauth_requests SET claimed=1 WHERE state=? AND browser_hash=? AND expires_at>? AND claimed=0
	AND (initiator_did='' OR EXISTS(SELECT 1 FROM oauth_grants g WHERE g.did=oauth_requests.initiator_did AND g.session_id=oauth_requests.initiator_session))`,
		state, browserHash, time.Now().Unix())
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		if err != nil {
			return err
		}
		return errors.New("sign-in request was already used")
	}
	return nil
}

func (s *Store) GetAuthRequestInfo(ctx context.Context, state string) (*oauth.AuthRequestData, error) {
	consent, ok := ctx.Value(authConsentKey).(consentContext)
	if !ok || consent.state != state {
		return nil, errors.New("sign-in callback is not bound to a browser")
	}
	var data []byte
	err := s.DB.QueryRowContext(ctx, `SELECT data FROM oauth_requests WHERE state=? AND browser_hash=? AND expires_at>? AND claimed=1`,
		state, consent.browserHash, time.Now().Unix()).Scan(&data)
	if err != nil {
		return nil, err
	}
	var info oauth.AuthRequestData
	if err := json.Unmarshal(data, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

func (s *Store) DeleteAuthRequestInfo(ctx context.Context, state string) error {
	consent, ok := ctx.Value(authConsentKey).(consentContext)
	if !ok || consent.state != state {
		return errors.New("sign-in callback is not bound to a browser")
	}
	_, err := s.DB.ExecContext(ctx, `DELETE FROM oauth_requests WHERE state=? AND browser_hash=?`, state, consent.browserHash)
	return err
}

// Browser logout ends the current consent, even if an in-flight refresh just
// advanced its scope version. The transaction still binds to this browser's
// session ID, so an old browser cannot delete a replacement consent.
func (s *Store) endBrowserSession(ctx context.Context, viewer *Viewer) error {
	if viewer == nil {
		return ErrNotSignedIn
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.
	result, err := tx.ExecContext(ctx, `DELETE FROM oauth_grants WHERE did=? AND session_id=?`, viewer.DID, viewer.SessionID)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		if err != nil {
			return err
		}
		return ErrNotSignedIn
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM oauth_browsers WHERE did=? AND session_id=?`, viewer.DID, viewer.SessionID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM oauth_requests WHERE initiator_did=? AND initiator_session=?`, viewer.DID, viewer.SessionID); err != nil {
		return err
	}
	return tx.Commit()
}
