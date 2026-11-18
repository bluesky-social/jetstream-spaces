package main

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

const sessionCookieName = "__Host-demo-session"
const oauthCookieName = "__Host-demo-oauth"

func newOAuth(ctx context.Context, cfg Config, store *Store, dir identity.Directory) (*oauth.ClientApp, error) {
	if _, err := syntax.ParseNSID(cfg.SpaceType); err != nil {
		return nil, err
	}
	if _, err := syntax.ParseNSID(cfg.ActivityCollection); err != nil {
		return nil, err
	}
	if _, err := syntax.ParseNSID(cfg.CheerCollection); err != nil {
		return nil, err
	}
	config, err := configureOAuthClient(ctx, store, cfg)
	if err != nil {
		return nil, err
	}
	config.Scopes = trailfeedOAuthScopes(cfg)
	config.UserAgent = "jetstream-spaces-demo"
	app := oauth.NewClientApp(config, store)
	app.Dir = dir
	app.Client.Timeout = 12 * time.Second
	app.Client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	app.Resolver.Client.CheckRedirect = app.Client.CheckRedirect
	return app, nil
}

func trailfeedOAuthScopes(cfg Config) []string {
	blobScope := "blob?" + url.Values{"accept": {gpxMIME, tcxMIME, fitMIME}}.Encode()
	return []string{
		"atproto",
		blobScope,
		"space:" + cfg.SpaceType + "?authority=*&skey=self&action=read",
		"space:" + cfg.SpaceType + "?authority=self&skey=self&collection=" + cfg.ActivityCollection + "&collection=" + cfg.CheerCollection + "&action=read_self&action=create&action=delete&manage=create&manage=update",
	}
}

func samePDS(left, right string) bool {
	parse := func(raw string) (*url.URL, bool) {
		u, err := url.Parse(raw)
		return u, err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil &&
			u.Port() == "" && (u.Path == "" || u.Path == "/") && u.RawQuery == "" && u.Fragment == ""
	}
	l, lok := parse(left)
	r, rok := parse(right)
	return lok && rok && strings.EqualFold(l.Host, r.Host)
}

func (a *App) registerAuth(mux *http.ServeMux) {
	mux.HandleFunc("GET /login", a.login)
	mux.HandleFunc("POST /login", a.login)
	mux.HandleFunc("GET /oauth/callback", a.oauthCallback)
	mux.HandleFunc("POST /logout", a.logout)
	metadataPath := strings.TrimPrefix(a.oauth.Config.ClientID, a.cfg.PublicURL)
	mux.HandleFunc("GET "+metadataPath, func(w http.ResponseWriter, r *http.Request) {
		metadata := a.oauth.Config.ClientMetadata()
		if a.oauth.Config.IsConfidential() {
			jwks := a.oauth.Config.PublicJWKS()
			metadata.JWKS = &jwks
		}
		name := "Trails"
		metadata.ClientName = &name
		metadata.ClientURI = &a.cfg.PublicURL
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(metadata)
	})
}

func (a *App) setAuthCookie(w http.ResponseWriter, name, value string, lifetime time.Duration) {
	cookie := &http.Cookie{
		Name: name, Value: value, Path: "/", Secure: true, HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
	}
	if lifetime <= 0 {
		cookie.MaxAge = -1
		cookie.Expires = time.Unix(1, 0)
	} else {
		cookie.MaxAge = int(lifetime.Seconds())
		cookie.Expires = time.Now().Add(lifetime)
	}
	http.SetCookie(w, cookie)
}

func authCookieToken(r *http.Request, name string) string {
	var token string
	for _, cookie := range r.Cookies() {
		if cookie.Name == name {
			// Duplicate security cookies are ambiguous. Do not pick one.
			if token != "" || !validAuthToken(cookie.Value) {
				return ""
			}
			token = cookie.Value
		}
	}
	return token
}

func (a *App) login(w http.ResponseWriter, r *http.Request) {
	a.policyMu.RLock()
	viewer, err := a.currentViewer(r)
	if err != nil {
		a.policyMu.RUnlock()
		webError(w, "Sign-in failed. Try again.", http.StatusInternalServerError)
		return
	}
	if r.Method == http.MethodPost {
		r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
		if !a.requireCSRF(w, r, viewer) {
			a.policyMu.RUnlock()
			return
		}
	}
	a.policyMu.RUnlock()
	// Start at the configured PDS, not at an arbitrary account or URL supplied
	// by the request. The SDK still verifies the returned account identity.
	authServer, err := a.oauth.Resolver.ResolveAuthServerURL(r.Context(), a.cfg.PDSURL)
	if err != nil {
		webError(w, "Your account provider did not answer. Try signing in again.", http.StatusBadGateway)
		return
	}
	browser, err := randomAuthToken()
	if err != nil {
		webError(w, "Sign-in failed. Try again.", http.StatusInternalServerError)
		return
	}
	ctx := context.WithValue(r.Context(), authBrowserKey, authTokenHash(browser))
	if viewer != nil {
		ctx = context.WithValue(ctx, authInitiatorKey, *viewer)
	}
	redirect, err := a.oauth.StartAuthFlow(ctx, authServer)
	if err != nil {
		webError(w, "Your account provider could not start sign-in. Try again.", http.StatusBadGateway)
		return
	}
	a.setAuthCookie(w, oauthCookieName, browser, authRequestLifetime)
	http.Redirect(w, r, redirect, http.StatusSeeOther)
}

func (a *App) oauthCallback(w http.ResponseWriter, r *http.Request) {
	// Never expose callback parameters or SDK errors. They can contain secrets
	// or untrusted text from an authorization server.
	if len(r.URL.RawQuery) > 16<<10 {
		webError(w, "The sign-in response was too large. Start sign-in again.", http.StatusBadRequest)
		return
	}
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		webError(w, "The sign-in response was not valid. Start sign-in again.", http.StatusBadRequest)
		return
	}
	for _, name := range []string{"state", "iss", "code", "error"} {
		if len(params[name]) > 1 {
			webError(w, "The sign-in response was not valid. Start sign-in again.", http.StatusBadRequest)
			return
		}
	}
	state := params.Get("state")
	browser := authCookieToken(r, oauthCookieName)
	if state == "" || len(state) > 256 || browser == "" {
		webError(w, "This browser did not start this sign-in. Start sign-in again.", http.StatusBadRequest)
		return
	}
	cookie, err := randomAuthToken()
	if err != nil {
		webError(w, "Sign-in failed. Try again.", http.StatusInternalServerError)
		return
	}
	csrf, err := randomAuthToken()
	if err != nil {
		webError(w, "Sign-in failed. Try again.", http.StatusInternalServerError)
		return
	}
	consent := consentContext{
		state: state, browserHash: authTokenHash(browser), pdsURL: a.cfg.PDSURL,
		cookieHash: authTokenHash(cookie), csrf: csrf,
	}
	ctx := context.WithValue(r.Context(), authConsentKey, consent)
	var hint syntax.SpaceRef
	// Defers run in reverse order: release the policy guard before retrying.
	defer func() {
		if hint != "" {
			a.notifySpaceHint(ctx, hint)
		}
	}()
	a.policyMu.Lock()
	defer a.policyMu.Unlock()
	if err := a.store.claimAuthRequest(ctx, state, consent.browserHash); err != nil {
		webError(w, "This sign-in expired or belongs to another browser. Start sign-in again.", http.StatusBadRequest)
		return
	}
	defer func() {
		if err := a.store.DeleteAuthRequestInfo(ctx, state); err != nil {
			slog.Error("could not delete completed sign-in request", "err", err)
		}
	}()
	a.setAuthCookie(w, oauthCookieName, "", 0)
	data, err := a.oauth.ProcessCallback(ctx, params)
	if err != nil {
		var rejection *oauth.AuthRequestCallbackError
		if errors.As(err, &rejection) && rejection.ErrorCode == "invalid_scope" {
			webError(w, "Your account provider rejected the permissions this app needs. Try again.", http.StatusBadRequest)
			return
		}
		webError(w, "Sign-in did not finish. Try again. If it still fails, try again later.", http.StatusBadRequest)
		return
	}
	// ProcessCallback verifies the account DID and saves through saveConsent,
	// which rejects any account whose actual PDS differs from configuration.
	var handle string
	if ident, err := a.dir.LookupDID(ctx, data.AccountDID); err == nil && ident.Handle != "" {
		handle = ident.Handle.String()
		_, _ = a.store.DB.ExecContext(ctx, `UPDATE oauth_browsers SET handle=? WHERE token_hash=?`, handle, consent.cookieHash)
	}
	a.setAuthCookie(w, sessionCookieName, cookie, browserSessionLifetime)
	created, spaceErr := a.ensureOwnSpace(ctx, data.AccountDID.String(), handle)
	notice := ""
	switch {
	case created:
		hint = a.ownSpaceRef(data.AccountDID.String())
		notice = "?notice=ready"
	case spaceErr != nil:
		slog.Warn("could not create space during sign-in", "did", data.AccountDID.String(), "err", spaceErr)
		notice = "?notice=setup-error"
	}
	http.Redirect(w, r, "/"+notice, http.StatusSeeOther)
}

func (a *App) currentViewer(r *http.Request) (*Viewer, error) {
	token := authCookieToken(r, sessionCookieName)
	if token == "" {
		return nil, nil
	}
	var v Viewer
	err := a.store.DB.QueryRowContext(r.Context(), `SELECT b.did,b.handle,b.session_id,b.csrf FROM oauth_browsers b
JOIN oauth_grants g ON g.did=b.did AND g.session_id=b.session_id
WHERE b.token_hash=? AND b.expires_at>?`, authTokenHash(token), time.Now().Unix()).
		Scan(&v.DID, &v.Handle, &v.SessionID, &v.CSRF)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &v, nil
}

// This helper intentionally takes no policy lock. Web handlers already hold
// the appropriate policy lock while checking and performing their operation.
func (a *App) requireCSRF(w http.ResponseWriter, r *http.Request, viewer *Viewer) bool {
	if viewer == nil {
		webError(w, "Sign in before you change anything.", http.StatusUnauthorized)
		return false
	}
	if r.Method != http.MethodPost {
		webError(w, "Use the form to make this change.", http.StatusMethodNotAllowed)
		return false
	}
	if origins := r.Header.Values("Origin"); len(origins) > 1 || (len(origins) == 1 && origins[0] != a.cfg.PublicURL) {
		webError(w, "Use the form on this site to make this change.", http.StatusForbidden)
		return false
	}
	if site := r.Header.Get("Sec-Fetch-Site"); site != "" && site != "same-origin" && site != "none" {
		webError(w, "Use the form on this site to make this change.", http.StatusForbidden)
		return false
	}
	if err := r.ParseForm(); err != nil || len(r.PostForm["csrf"]) != 1 || viewer.CSRF == "" ||
		subtle.ConstantTimeCompare([]byte(r.PostForm.Get("csrf")), []byte(viewer.CSRF)) != 1 {
		webError(w, "The form expired. Reload the page and try again.", http.StatusForbidden)
		return false
	}
	return true
}

func (a *App) userSession(ctx context.Context, did string) (*oauth.ClientSession, Grant, error) {
	g, err := a.store.CurrentGrant(ctx, did)
	if err != nil {
		return nil, Grant{}, err
	}
	account, err := syntax.ParseDID(did)
	if err != nil {
		return nil, Grant{}, err
	}
	session, err := a.oauth.ResumeSession(withGrant(ctx, g), account, g.SessionID)
	if err != nil {
		return nil, Grant{}, err
	}
	// The SDK keeps identity fields fixed; checking the PDS must not wait for
	// an in-flight token refresh before local logout can invalidate consent.
	if !samePDS(session.Data.HostURL, a.cfg.PDSURL) {
		return nil, Grant{}, ErrNoGrant
	}
	current, err := a.store.GrantCurrent(ctx, g)
	if err != nil {
		return nil, Grant{}, err
	}
	if !current {
		return nil, Grant{}, ErrNoGrant
	}
	return session, g, nil
}

func (a *App) viewerSession(ctx context.Context, viewer *Viewer) (*oauth.ClientSession, Grant, error) {
	if viewer == nil {
		return nil, Grant{}, ErrNotSignedIn
	}
	session, grant, err := a.userSession(ctx, viewer.DID)
	if err != nil {
		return nil, Grant{}, err
	}
	if grant.SessionID != viewer.SessionID {
		return nil, Grant{}, ErrNotSignedIn
	}
	return session, grant, nil
}

func (a *App) logout(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	a.policyMu.Lock()
	viewer, err := a.currentViewer(r)
	if err != nil {
		a.policyMu.Unlock()
		webError(w, "Sign-out failed. Try again.", http.StatusInternalServerError)
		return
	}
	if !a.requireCSRF(w, r, viewer) {
		a.policyMu.Unlock()
		return
	}
	// Capture the SDK session for best-effort remote revocation, but remove the
	// durable grant first. A late token refresh cannot recreate that grant.
	session, _, _ := a.viewerSession(r.Context(), viewer)
	err = a.store.endBrowserSession(r.Context(), viewer)
	a.policyMu.Unlock()
	if err != nil {
		webError(w, "Sign-out failed. Try again.", http.StatusInternalServerError)
		return
	}
	a.setAuthCookie(w, sessionCookieName, "", 0)
	a.setAuthCookie(w, oauthCookieName, "", 0)
	if session != nil && session.Data.AuthServerRevocationEndpoint != "" {
		// ClientApp.Logout holds the shared cache lock during remote revocation.
		// Revoke only this session here; durable grant checks fence cached handles.
		_ = session.RevokeSession(r.Context())
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}
