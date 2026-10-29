package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/indigo/atproto/identity"
)

type authTestTransport func(*http.Request) (*http.Response, error)

func (f authTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func authTestResponse(body string) *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

type authTestLogoutResponse struct {
	*httptest.ResponseRecorder
	localLogout chan struct{}
}

func (w *authTestLogoutResponse) Header() http.Header {
	select {
	case <-w.localLogout:
	default:
		close(w.localLogout)
	}
	return w.ResponseRecorder.Header()
}

func authTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	path := t.TempDir()
	s, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := initAuthStore(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	return s, path
}

func authTestToken(t *testing.T) string {
	t.Helper()
	token, err := randomAuthToken()
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func authTestData(t *testing.T) oauth.ClientSessionData {
	t.Helper()
	key, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	return oauth.ClientSessionData{
		AccountDID: "did:plc:abcdefghijklmnopqrstuvwx", SessionID: authTestToken(t),
		HostURL: "https://pds.example", AuthServerURL: "https://auth.example",
		AuthServerTokenEndpoint: "https://auth.example/token", AuthServerRevocationEndpoint: "https://auth.example/revoke",
		AccessToken: "test-access", RefreshToken: "test-refresh", DPoPPrivateKeyMultibase: key.Multibase(),
		Scopes: []string{"atproto", "space:com.example.privatefeed?authority=*&skey=self&action=read"},
	}
}

func authTestPending(t *testing.T, s *Store, sd oauth.ClientSessionData) (context.Context, string, string) {
	t.Helper()
	// These fixtures create consent directly for the public client unless a
	// confidential client already bound this store to its own identity.
	if _, err := s.DB.Exec(`INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)`, oauthClientIDSetting, "https://app.example/oauth-client-metadata/public.json"); err != nil {
		t.Fatal(err)
	}
	browser := authTestToken(t)
	cookie := authTestToken(t)
	csrf := authTestToken(t)
	info := oauth.AuthRequestData{
		State: sd.SessionID, AuthServerURL: sd.AuthServerURL,
		AuthServerTokenEndpoint: sd.AuthServerTokenEndpoint, AuthServerRevocationEndpoint: sd.AuthServerRevocationEndpoint,
		DPoPPrivateKeyMultibase: sd.DPoPPrivateKeyMultibase, PKCEVerifier: authTestToken(t), Scopes: sd.Scopes,
	}
	ctx := context.WithValue(context.Background(), authBrowserKey, authTokenHash(browser))
	if err := s.SaveAuthRequestInfo(ctx, info); err != nil {
		t.Fatal(err)
	}
	consent := consentContext{state: sd.SessionID, browserHash: authTokenHash(browser), pdsURL: sd.HostURL, cookieHash: authTokenHash(cookie), csrf: csrf}
	return context.WithValue(context.Background(), authConsentKey, consent), browser, cookie
}

func authTestConsent(t *testing.T, s *Store, sd oauth.ClientSessionData) (Grant, string, string) {
	t.Helper()
	ctx, browser, cookie := authTestPending(t, s, sd)
	if err := s.claimAuthRequest(ctx, sd.SessionID, authTokenHash(browser)); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSession(ctx, sd); err != nil {
		t.Fatal(err)
	}
	g, err := s.CurrentGrant(context.Background(), sd.AccountDID.String())
	if err != nil {
		t.Fatal(err)
	}
	return g, cookie, ctx.Value(authConsentKey).(consentContext).csrf
}

func authTestApp(t *testing.T, s *Store) *App {
	t.Helper()
	cfg := Config{PDSURL: "https://pds.example", PublicURL: "https://app.example", OAuthClientMode: "public", SpaceType: "com.example.privatefeed", PostCollection: "com.example.privatepost", SyncURL: "http://127.0.0.1:3002", NotificationService: "did:web:app.example#space-sync"}
	dir := identity.NewMockDirectory()
	oauthApp, err := newOAuth(context.Background(), cfg, s, dir)
	if err != nil {
		t.Fatal(err)
	}
	app := &App{cfg: cfg, store: s, oauth: oauthApp, dir: dir, brokerSecret: "test-broker"}
	configureSyncTestServer(t, app)
	return app
}

func TestAuthConsentSurvivesRestartAndBrowserExpiry(t *testing.T) {
	ctx := context.Background()
	s, path := authTestStore(t)
	sd := authTestData(t)
	grant, cookie, csrf := authTestConsent(t, s, sd)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := initAuthStore(ctx, reopened); err != nil {
		t.Fatal(err)
	}
	app := authTestApp(t, reopened)
	request := httptest.NewRequest(http.MethodGet, "https://app.example/", nil)
	request.AddCookie(&http.Cookie{Name: sessionCookieName, Value: cookie})
	viewer, err := app.currentViewer(request)
	if err != nil || viewer == nil || viewer.CSRF != csrf || viewer.SessionID != grant.SessionID {
		t.Fatalf("saved browser session did not resume: viewer=%v error=%v", viewer != nil, err)
	}
	session, resumed, err := app.userSession(ctx, sd.AccountDID.String())
	if err != nil || session == nil || resumed.GrantID != grant.GrantID || resumed.Version != grant.Version {
		t.Fatalf("saved consent did not resume: error=%v", err)
	}
	if _, err := reopened.DB.Exec(`UPDATE oauth_browsers SET expires_at=?`, time.Now().Add(-time.Minute).Unix()); err != nil {
		t.Fatal(err)
	}
	if viewer, err := app.currentViewer(request); err != nil || viewer != nil {
		t.Fatalf("expired browser session remained signed in: error=%v", err)
	}
	if _, _, err := app.userSession(ctx, sd.AccountDID.String()); err != nil {
		t.Fatalf("browser expiry removed background consent: %v", err)
	}
}

func TestAuthReplacementAndScopeVersionFenceStaleWork(t *testing.T) {
	ctx := context.Background()
	s, _ := authTestStore(t)
	sd := authTestData(t)
	first, oldCookie, _ := authTestConsent(t, s, sd)
	rotated := sd
	rotated.AccessToken = "rotated-test-access"
	rotated.Scopes = append([]string{"atproto"}, sd.Scopes...)
	if err := s.SaveSession(withGrant(ctx, first), rotated); err != nil {
		t.Fatal(err)
	}
	ordinary, err := s.CurrentGrant(ctx, first.DID)
	if err != nil || ordinary.Version != first.Version || ordinary.GrantID != first.GrantID {
		t.Fatalf("ordinary refresh changed the consent generation: %v", err)
	}
	rotated.Scopes = []string{"atproto"}
	if err := s.SaveSession(withGrant(ctx, ordinary), rotated); err != nil {
		t.Fatal(err)
	}
	narrowed, err := s.CurrentGrant(ctx, first.DID)
	if err != nil || narrowed.Version != ordinary.Version+1 || narrowed.GrantID != first.GrantID {
		t.Fatalf("scope narrowing did not advance version: %v", err)
	}
	if current, err := s.GrantCurrent(ctx, first); err != nil || current {
		t.Fatalf("old scope generation still current: %v", err)
	}
	if _, err := s.GetSession(withGrant(ctx, first), sd.AccountDID, sd.SessionID); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("stale conditional read succeeded: %v", err)
	}
	if err := s.SaveSession(withGrant(ctx, first), sd); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("stale conditional save succeeded: %v", err)
	}
	if err := s.DeleteSession(withGrant(ctx, first), sd.AccountDID, sd.SessionID); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("stale conditional delete succeeded: %v", err)
	}
	replacement := authTestData(t)
	replacement.AccountDID = sd.AccountDID
	latest, _, _ := authTestConsent(t, s, replacement)
	if latest.GrantID == first.GrantID || latest.SessionID == first.SessionID {
		t.Fatal("new consent retained the earlier generation")
	}
	if err := s.SaveSession(withGrant(ctx, narrowed), rotated); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("old consent overwrote replacement: %v", err)
	}
	if err := s.DeleteSession(withGrant(ctx, narrowed), sd.AccountDID, sd.SessionID); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("old consent deleted replacement: %v", err)
	}
	app := authTestApp(t, s)
	r := httptest.NewRequest(http.MethodGet, "https://app.example/", nil)
	r.AddCookie(&http.Cookie{Name: sessionCookieName, Value: oldCookie})
	if v, err := app.currentViewer(r); err != nil || v != nil {
		t.Fatalf("old browser retained replacement consent: %v", err)
	}
	if _, _, err := app.viewerSession(ctx, &Viewer{DID: sd.AccountDID.String(), SessionID: first.SessionID}); !errors.Is(err, ErrNotSignedIn) {
		t.Fatalf("old viewer resumed replacement consent: %v", err)
	}
}

func TestAuthSessionSavesCannotChangeConsentIdentity(t *testing.T) {
	s, _ := authTestStore(t)
	sd := authTestData(t)
	grant, _, _ := authTestConsent(t, s, sd)
	other := authTestData(t)
	for _, tc := range []struct {
		name   string
		change func(*oauth.ClientSessionData)
	}{
		{name: "account", change: func(data *oauth.ClientSessionData) { data.AccountDID = "did:plc:zyxwvutsrqponmlkjihgfedcb" }},
		{name: "session", change: func(data *oauth.ClientSessionData) { data.SessionID = other.SessionID }},
		{name: "PDS", change: func(data *oauth.ClientSessionData) { data.HostURL = "https://other.example" }},
		{name: "authorization server", change: func(data *oauth.ClientSessionData) { data.AuthServerURL = "https://other.example" }},
		{name: "token endpoint", change: func(data *oauth.ClientSessionData) { data.AuthServerTokenEndpoint = "https://other.example/token" }},
		{name: "revocation endpoint", change: func(data *oauth.ClientSessionData) {
			data.AuthServerRevocationEndpoint = "https://other.example/revoke"
		}},
		{name: "signing key", change: func(data *oauth.ClientSessionData) { data.DPoPPrivateKeyMultibase = other.DPoPPrivateKeyMultibase }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := sd
			tc.change(&changed)
			if err := s.SaveSession(t.Context(), changed); err == nil {
				t.Fatal("session save changed the consent identity")
			}
			if current, err := s.GrantCurrent(t.Context(), grant); err != nil || !current {
				t.Fatalf("rejected save changed the consent generation: %v", err)
			}
			saved, err := s.GetSession(t.Context(), sd.AccountDID, sd.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			want, _ := json.Marshal(sd)
			got, _ := json.Marshal(saved)
			if string(got) != string(want) {
				t.Fatal("rejected save changed the durable session")
			}
		})
	}
}

func TestAuthSessionRequiresCurrentConfiguredPDS(t *testing.T) {
	s, _ := authTestStore(t)
	sd := authTestData(t)
	grant, _, _ := authTestConsent(t, s, sd)
	app := authTestApp(t, s)
	if _, _, err := app.userSession(t.Context(), grant.DID); err != nil {
		t.Fatal(err)
	}
	app.cfg.PDSURL = "https://other.example"
	if _, _, err := app.userSession(t.Context(), grant.DID); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("cached session bypassed the configured PDS: %v", err)
	}
	restarted := authTestApp(t, s)
	restarted.cfg.PDSURL = app.cfg.PDSURL
	if _, _, err := restarted.userSession(t.Context(), grant.DID); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("restored session bypassed the configured PDS: %v", err)
	}
}

func TestAuthBrowserBoundStateIsSingleUseAndExpires(t *testing.T) {
	ctx := context.Background()
	s, _ := authTestStore(t)
	sd := authTestData(t)
	consent, browser, _ := authTestPending(t, s, sd)
	if err := s.claimAuthRequest(ctx, sd.SessionID, authTokenHash(authTestToken(t))); err == nil {
		t.Fatal("another browser claimed the sign-in state")
	}
	if _, err := s.GetAuthRequestInfo(ctx, sd.SessionID); err == nil {
		t.Fatal("unbound callback loaded sign-in state")
	}
	if err := s.claimAuthRequest(ctx, sd.SessionID, authTokenHash(browser)); err != nil {
		t.Fatal(err)
	}
	if err := s.claimAuthRequest(ctx, sd.SessionID, authTokenHash(browser)); err == nil {
		t.Fatal("callback state was claimed twice")
	}
	if err := s.SaveSession(consent, sd); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSession(consent, sd); err == nil {
		t.Fatal("consumed callback restored consent")
	}
	expired := authTestData(t)
	_, expiredBrowser, _ := authTestPending(t, s, expired)
	if _, err := s.DB.Exec(`UPDATE oauth_requests SET expires_at=? WHERE state=?`, time.Now().Add(-time.Minute).Unix(), expired.SessionID); err != nil {
		t.Fatal(err)
	}
	if err := s.claimAuthRequest(ctx, expired.SessionID, authTokenHash(expiredBrowser)); err == nil {
		t.Fatal("expired callback state was accepted")
	}
	if err := s.SaveSession(ctx, authTestData(t)); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("unbound save could create a consent: %v", err)
	}
}

func TestAuthCSRFRequiresBodyTokenAndSameOrigin(t *testing.T) {
	s, _ := authTestStore(t)
	app := authTestApp(t, s)
	token := authTestToken(t)
	viewer := &Viewer{CSRF: token}
	for _, tc := range []struct {
		name, origin, site, body, query string
		ok                              bool
	}{
		{name: "same origin", origin: app.cfg.PublicURL, site: "same-origin", body: "csrf=" + token, ok: true},
		{name: "no origin", body: "csrf=" + token, ok: true},
		{name: "foreign origin", origin: "https://other.example", body: "csrf=" + token},
		{name: "null origin", origin: "null", body: "csrf=" + token},
		{name: "cross-site metadata", origin: app.cfg.PublicURL, site: "cross-site", body: "csrf=" + token},
		{name: "same-site metadata", origin: app.cfg.PublicURL, site: "same-site", body: "csrf=" + token},
		{name: "missing token"},
		{name: "wrong token", body: "csrf=wrong"},
		{name: "query only", query: "?csrf=" + token},
		{name: "duplicate token", body: "csrf=" + token + "&csrf=" + token},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, app.cfg.PublicURL+"/posts"+tc.query, strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
			}
			if tc.site != "" {
				r.Header.Set("Sec-Fetch-Site", tc.site)
			}
			if got := app.requireCSRF(httptest.NewRecorder(), r, viewer); got != tc.ok {
				t.Fatalf("CSRF decision=%v want=%v", got, tc.ok)
			}
		})
	}
}

func TestAuthSDKRefreshAdvancesScopeVersionAndReusesSDKCache(t *testing.T) {
	ctx := context.Background()
	s, _ := authTestStore(t)
	sd := authTestData(t)
	grant, _, _ := authTestConsent(t, s, sd)
	app := authTestApp(t, s)
	app.oauth.Client.Transport = authTestTransport(func(r *http.Request) (*http.Response, error) {
		return authTestResponse(`{"access_token":"next-test-access","refresh_token":"next-test-refresh","scope":"atproto"}`), nil
	})
	one, _, err := app.userSession(ctx, grant.DID)
	if err != nil {
		t.Fatal(err)
	}
	two, _, err := app.userSession(ctx, grant.DID)
	if err != nil || one != two {
		t.Fatalf("account did not share one SDK refresh runtime: %v", err)
	}
	cached, err := app.oauth.ResumeSession(ctx, sd.AccountDID, sd.SessionID)
	if err != nil || cached != one {
		t.Fatalf("app did not reuse the SDK's cached session: %v", err)
	}
	if _, err := one.RefreshTokens(ctx); err != nil {
		t.Fatal(err)
	}
	now, err := s.CurrentGrant(ctx, grant.DID)
	if err != nil || now.Version != grant.Version+1 || now.GrantID != grant.GrantID {
		t.Fatalf("SDK scope narrowing was not versioned: %v", err)
	}
	// The SDK's next nonce save must use the same consent after its own scope
	// change, without a second cache or a captured scope version.
	if err := one.UpdateHostDPoPNonce(ctx, "next-test-nonce"); err != nil {
		t.Fatalf("SDK callback retained a stale version after its own save: %v", err)
	}
	saved, err := s.GetSession(ctx, sd.AccountDID, sd.SessionID)
	if err != nil || saved.DPoPHostNonce != "next-test-nonce" {
		t.Fatalf("SDK nonce update was not durable: %v", err)
	}
	again, current, err := app.userSession(ctx, grant.DID)
	if err != nil || again != one || current.Version != now.Version || len(current.Scopes) != 1 || current.Scopes[0] != "atproto" {
		t.Fatalf("scope change did not retain the shared SDK session and current grant: %v", err)
	}
}

func TestAuthLateSDKRefreshCannotRestoreLogoutOrReplacement(t *testing.T) {
	for _, replace := range []bool{false, true} {
		name := "logout"
		if replace {
			name = "replacement"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s, _ := authTestStore(t)
			sd := authTestData(t)
			original, _, _ := authTestConsent(t, s, sd)
			app := authTestApp(t, s)
			started := make(chan struct{})
			release := make(chan struct{})
			app.oauth.Client.Transport = authTestTransport(func(r *http.Request) (*http.Response, error) {
				close(started)
				<-release
				return authTestResponse(`{"access_token":"late-test-access","refresh_token":"late-test-refresh","scope":"atproto"}`), nil
			})
			session, _, err := app.userSession(ctx, original.DID)
			if err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			go func() { _, err := session.RefreshTokens(ctx); result <- err }()
			<-started
			var replacement Grant
			if replace {
				latest := authTestData(t)
				latest.AccountDID = sd.AccountDID
				replacement, _, _ = authTestConsent(t, s, latest)
			} else if err := s.endBrowserSession(ctx, &Viewer{DID: original.DID, SessionID: original.SessionID}); err != nil {
				t.Fatal(err)
			}
			close(release)
			if err := <-result; !errors.Is(err, ErrNoGrant) {
				t.Fatalf("late refresh was not fenced: %v", err)
			}
			current, err := s.CurrentGrant(ctx, original.DID)
			if replace {
				if err != nil || current.GrantID != replacement.GrantID || current.Version != replacement.Version {
					t.Fatalf("late refresh changed replacement consent: %v", err)
				}
				next, grant, err := app.userSession(ctx, original.DID)
				if err != nil || next == session || grant.GrantID != replacement.GrantID {
					t.Fatalf("replacement did not select its own SDK session: %v", err)
				}
				if err := s.DeleteSession(ctx, sd.AccountDID, sd.SessionID); err != nil {
					t.Fatalf("SDK cleanup could not finish deleting the old session: %v", err)
				}
				if current, err := s.GrantCurrent(ctx, replacement); err != nil || !current {
					t.Fatalf("old SDK cleanup deleted replacement consent: %v", err)
				}
			} else if !errors.Is(err, ErrNoGrant) {
				t.Fatalf("late refresh restored logout: %v", err)
			}
		})
	}
}

func TestAuthCallbackRejectsOtherBrowserAndActualPDSMismatch(t *testing.T) {
	s, _ := authTestStore(t)
	sd := authTestData(t)
	_, browser, _ := authTestPending(t, s, sd)
	app := authTestApp(t, s)
	dir := app.dir.(*identity.MockDirectory)
	dir.Insert(identity.Identity{DID: sd.AccountDID, Handle: "user.example", Services: map[string]identity.ServiceEndpoint{
		"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: "https://other-pds.example"},
	}})
	var tokenRequests atomic.Int32
	app.oauth.Client.Transport = authTestTransport(func(r *http.Request) (*http.Response, error) {
		tokenRequests.Add(1)
		body, _ := json.Marshal(map[string]string{"access_token": "test-access", "refresh_token": "test-refresh", "sub": sd.AccountDID.String(), "scope": "atproto", "token_type": "DPoP"})
		return authTestResponse(string(body)), nil
	})
	app.oauth.Resolver.Client.Transport = authTestTransport(func(r *http.Request) (*http.Response, error) {
		return authTestResponse(`{"authorization_servers":["https://auth.example"]}`), nil
	})
	callback := "https://app.example/oauth/callback?" + url.Values{"state": {sd.SessionID}, "iss": {sd.AuthServerURL}, "code": {"test-code"}}.Encode()
	other := httptest.NewRequest(http.MethodGet, callback, nil)
	other.AddCookie(&http.Cookie{Name: oauthCookieName, Value: authTestToken(t)})
	response := httptest.NewRecorder()
	app.oauthCallback(response, other)
	if response.Code != http.StatusBadRequest || tokenRequests.Load() != 0 {
		t.Fatal("another browser reached the token endpoint")
	}
	own := httptest.NewRequest(http.MethodGet, callback, nil)
	own.AddCookie(&http.Cookie{Name: oauthCookieName, Value: browser})
	response = httptest.NewRecorder()
	app.oauthCallback(response, own)
	if response.Code != http.StatusBadRequest || tokenRequests.Load() != 1 {
		t.Fatal("actual account PDS mismatch did not fail after identity verification")
	}
	if _, err := s.CurrentGrant(context.Background(), sd.AccountDID.String()); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("PDS mismatch saved a grant: %v", err)
	}
}

func TestAuthScopeRejectionDoesNotExchangeTokensOrExposeCallbackData(t *testing.T) {
	s, _ := authTestStore(t)
	sd := authTestData(t)
	_, browser, _ := authTestPending(t, s, sd)
	app := authTestApp(t, s)
	var requests atomic.Int32
	app.oauth.Client.Transport = authTestTransport(func(r *http.Request) (*http.Response, error) {
		requests.Add(1)
		return nil, errors.New("scope rejection must not contact the token endpoint")
	})
	server := httptest.NewServer(testHandler(t, app))
	defer server.Close()
	privateDescription := "private-callback-secret-value"
	callback := server.URL + "/oauth/callback?" + url.Values{
		"state": {sd.SessionID}, "iss": {sd.AuthServerURL}, "error": {"invalid_scope"},
		"error_description": {privateDescription}, "error_uri": {"https://untrusted.example/" + privateDescription},
	}.Encode()
	r, err := http.NewRequest(http.MethodGet, callback, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.AddCookie(&http.Cookie{Name: oauthCookieName, Value: browser})
	response, err := server.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	if closeErr := response.Body.Close(); closeErr != nil {
		t.Error(closeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusBadRequest || strings.Contains(string(body), privateDescription) || strings.Contains(string(body), sd.SessionID) {
		t.Fatalf("scope refusal exposed callback data or changed status: %d", response.StatusCode)
	}
	if requests.Load() != 0 {
		t.Fatal("a scope refusal reached the token endpoint")
	}
	if _, err := s.CurrentGrant(t.Context(), sd.AccountDID.String()); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("scope refusal created consent: %v", err)
	}
}

func TestAuthLogoutRemovesConsentBeforeRemoteRevocation(t *testing.T) {
	s, _ := authTestStore(t)
	sd := authTestData(t)
	grant, cookie, csrf := authTestConsent(t, s, sd)
	app := authTestApp(t, s)
	var revoked atomic.Int32
	app.oauth.Client.Transport = authTestTransport(func(r *http.Request) (*http.Response, error) {
		if _, err := s.CurrentGrant(r.Context(), grant.DID); !errors.Is(err, ErrNoGrant) {
			t.Error("remote revocation started before durable logout")
		}
		revoked.Add(1)
		return authTestResponse(""), nil
	})
	r := httptest.NewRequest(http.MethodPost, "https://app.example/logout", strings.NewReader(url.Values{"csrf": {csrf}}.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Header.Set("Origin", "https://app.example")
	r.AddCookie(&http.Cookie{Name: sessionCookieName, Value: cookie})
	w := httptest.NewRecorder()
	app.logout(w, r)
	if w.Code != http.StatusSeeOther || revoked.Load() != 2 {
		t.Fatalf("logout did not revoke both tokens after local invalidation: status=%d calls=%d", w.Code, revoked.Load())
	}
	for _, cleared := range w.Result().Cookies() {
		if !cleared.Secure || !cleared.HttpOnly || cleared.Path != "/" || cleared.SameSite != http.SameSiteLaxMode || cleared.MaxAge != -1 {
			t.Fatal("logout did not clear its secure browser cookie")
		}
	}
}

func TestAuthPendingLoginCannotRestoreConsentDuringLogout(t *testing.T) {
	s, _ := authTestStore(t)
	sd := authTestData(t)
	grant, cookie, csrf := authTestConsent(t, s, sd)
	app := authTestApp(t, s)
	browser := authTestToken(t)
	startCtx := context.WithValue(t.Context(), authBrowserKey, authTokenHash(browser))
	startCtx = context.WithValue(startCtx, authInitiatorKey, Viewer{DID: grant.DID, SessionID: grant.SessionID})
	info := oauth.AuthRequestData{State: authTestToken(t)}
	if err := s.SaveAuthRequestInfo(startCtx, info); err != nil {
		t.Fatal(err)
	}
	revoking := make(chan struct{}, 2)
	release := make(chan struct{})
	done := make(chan struct{})
	app.oauth.Client.Transport = authTestTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != sd.AuthServerRevocationEndpoint {
			t.Error("a pre-logout callback contacted the account service")
			return nil, errors.New("unexpected OAuth exchange after logout")
		}
		revoking <- struct{}{}
		<-release
		return authTestResponse(""), nil
	})
	r := httptest.NewRequest(http.MethodPost, "https://app.example/logout", strings.NewReader(url.Values{"csrf": {csrf}}.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.AddCookie(&http.Cookie{Name: sessionCookieName, Value: cookie})
	go func() {
		defer close(done)
		app.logout(httptest.NewRecorder(), r)
	}()
	defer func() { close(release); <-done }()
	select {
	case <-revoking:
	case <-time.After(5 * time.Second):
		t.Fatal("logout did not reach remote revocation")
	}
	callback := httptest.NewRequest(http.MethodGet, "https://app.example/oauth/callback?"+url.Values{"state": {info.State}, "iss": {sd.AuthServerURL}, "code": {"pending-code"}}.Encode(), nil)
	callback.AddCookie(&http.Cookie{Name: oauthCookieName, Value: browser})
	w := httptest.NewRecorder()
	app.oauthCallback(w, callback)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("pre-logout callback was not refused: %d", w.Code)
	}
	if _, err := s.CurrentGrant(t.Context(), grant.DID); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("pending callback restored logged-out consent: %v", err)
	}
	// A PAR request that started before logout cannot save its result afterward.
	info.State = authTestToken(t)
	if err := s.SaveAuthRequestInfo(startCtx, info); !errors.Is(err, ErrNotSignedIn) {
		t.Fatalf("late login start survived logout: %v", err)
	}
}

func TestAuthLoginDiscoversConfiguredPDSAndCompletesBoundCallback(t *testing.T) {
	for _, mode := range []string{"public", "confidential"} {
		t.Run(mode, func(t *testing.T) {
			s, _ := authTestStore(t)
			app := clientModeTestApp(t, s, mode)
			did := authTestData(t).AccountDID
			app.dir.(*identity.MockDirectory).Insert(identity.Identity{
				DID: did, Handle: "user.example", Services: map[string]identity.ServiceEndpoint{
					"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: app.cfg.PDSURL},
				},
			})
			metadata, _ := clientModeMetadata(t, app)
			var pub atcrypto.PublicKey
			if mode == "confidential" {
				pub = clientModePublicKey(t, metadata)
			} else if metadata.JWKS != nil {
				t.Fatal("public client metadata published a key")
			}
			var state string
			var discovered atomic.Int32
			usedAssertions := map[string]bool{}
			transport := authTestTransport(func(r *http.Request) (*http.Response, error) {
				switch r.URL.String() {
				case "https://pds.example/.well-known/oauth-protected-resource":
					discovered.Add(1)
					return authTestResponse(`{"authorization_servers":["https://auth.example"]}`), nil
				case "https://auth.example/.well-known/oauth-authorization-server":
					return authTestResponse(`{
"issuer":"https://auth.example","authorization_endpoint":"https://auth.example/authorize",
"token_endpoint":"https://auth.example/token","pushed_authorization_request_endpoint":"https://auth.example/par",
"response_types_supported":["code"],"grant_types_supported":["authorization_code","refresh_token"],
"code_challenge_methods_supported":["S256"],"token_endpoint_auth_methods_supported":["none","private_key_jwt"],
"token_endpoint_auth_signing_alg_values_supported":["ES256"],"scopes_supported":["atproto"],
"authorization_response_iss_parameter_supported":true,"require_pushed_authorization_requests":true,
"dpop_signing_alg_values_supported":["ES256"],"client_id_metadata_document_supported":true}`), nil
				case "https://auth.example/par":
					if err := r.ParseForm(); err != nil {
						t.Fatal(err)
					}
					state = r.PostForm.Get("state")
					if state == "" || r.PostForm.Get("code_challenge_method") != "S256" || r.Header.Get("DPoP") == "" {
						t.Fatal("SDK did not send state, PKCE, and DPoP")
					}
					if mode == "confidential" {
						clientModeVerifyAssertion(t, r, app.oauth.Config.ClientID, "https://auth.example", "https://auth.example/par", pub, usedAssertions)
					} else {
						clientModeRequireNoAssertion(t, r)
					}
					return authTestResponse(`{"request_uri":"urn:test:request","expires_in":600}`), nil
				case "https://auth.example/token":
					if mode == "confidential" {
						clientModeVerifyAssertion(t, r, app.oauth.Config.ClientID, "https://auth.example", "https://auth.example/token", pub, usedAssertions)
					} else {
						clientModeRequireNoAssertion(t, r)
					}
					body, _ := json.Marshal(map[string]string{
						"access_token": "round-trip-test-access", "refresh_token": "round-trip-test-refresh", "sub": did.String(), "scope": "atproto",
					})
					return authTestResponse(string(body)), nil
				default:
					t.Fatalf("OAuth followed an unexpected target: %s", r.URL.Host)
					return nil, errors.New("unexpected OAuth target")
				}
			})
			app.oauth.Client.Transport = transport
			app.oauth.Resolver.Client.Transport = transport
			request := httptest.NewRequest(http.MethodGet, "https://app.example/login?identifier=https://untrusted.example", nil)
			response := httptest.NewRecorder()
			app.login(response, request)
			if response.Code != http.StatusSeeOther || discovered.Load() != 1 {
				t.Fatalf("login did not discover the configured PDS: status=%d", response.Code)
			}
			redirect, err := url.Parse(response.Header().Get("Location"))
			if err != nil || redirect.Host != "auth.example" || redirect.Query().Get("request_uri") != "urn:test:request" {
				t.Fatal("login did not redirect through the discovered authorization server")
			}
			var browserCookie *http.Cookie
			for _, cookie := range response.Result().Cookies() {
				if cookie.Name == oauthCookieName {
					browserCookie = cookie
				}
			}
			if browserCookie == nil || !browserCookie.Secure || !browserCookie.HttpOnly || browserCookie.SameSite != http.SameSiteLaxMode {
				t.Fatal("login did not set a protected browser-binding cookie")
			}
			callbackURL := "https://app.example/oauth/callback?" + url.Values{"state": {state}, "iss": {"https://auth.example"}, "code": {"round-trip-test-code"}}.Encode()
			request = httptest.NewRequest(http.MethodGet, callbackURL, nil)
			request.AddCookie(browserCookie)
			response = httptest.NewRecorder()
			app.oauthCallback(response, request)
			if response.Code != http.StatusSeeOther {
				t.Fatalf("bound OAuth callback did not finish: status=%d", response.Code)
			}
			var sessionCookie *http.Cookie
			for _, cookie := range response.Result().Cookies() {
				if cookie.Name == sessionCookieName {
					sessionCookie = cookie
				}
			}
			if sessionCookie == nil || sessionCookie.Value == state {
				t.Fatal("callback did not create a separate opaque browser session")
			}
			request = httptest.NewRequest(http.MethodGet, "https://app.example/", nil)
			request.AddCookie(sessionCookie)
			viewer, err := app.currentViewer(request)
			if err != nil || viewer == nil || viewer.DID != did.String() || viewer.Handle != "user.example" || viewer.CSRF == "" {
				t.Fatalf("callback did not save the durable browser identity: %v", err)
			}
			grant, err := s.CurrentGrant(context.Background(), did.String())
			if err != nil || len(grant.Scopes) != 1 || grant.Scopes[0] != "atproto" {
				t.Fatalf("callback saved requested rather than actual granted scopes: %v", err)
			}
			if mode == "confidential" && len(usedAssertions) != 2 {
				t.Fatalf("expected one fresh assertion per PAR and token request, got %d", len(usedAssertions))
			}
			request = httptest.NewRequest(http.MethodGet, callbackURL, nil)
			request.AddCookie(browserCookie)
			response = httptest.NewRecorder()
			app.oauthCallback(response, request)
			if response.Code != http.StatusBadRequest {
				t.Fatal("successful callback state was reusable")
			}
		})
	}
}

func TestAuthLogoutDoesNotWaitForRefreshAndSurvivesRemoteFailure(t *testing.T) {
	s, _ := authTestStore(t)
	sd := authTestData(t)
	grant, cookie, csrf := authTestConsent(t, s, sd)
	app := authTestApp(t, s)
	session, _, err := app.userSession(t.Context(), grant.DID)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var revoked atomic.Int32
	app.oauth.Client.Transport = authTestTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() == sd.AuthServerTokenEndpoint {
			close(started)
			<-release
			return authTestResponse(`{"access_token":"late-access","refresh_token":"late-refresh","scope":"atproto"}`), nil
		}
		if r.URL.String() != sd.AuthServerRevocationEndpoint {
			t.Error("logout contacted an unexpected OAuth endpoint")
		}
		revoked.Add(1)
		return nil, errors.New("account service unavailable")
	})
	refreshed := make(chan error, 1)
	go func() { _, err := session.RefreshTokens(t.Context()); refreshed <- err }()
	<-started
	r := httptest.NewRequest(http.MethodPost, "https://app.example/logout", strings.NewReader(url.Values{"csrf": {csrf}}.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.AddCookie(&http.Cookie{Name: sessionCookieName, Value: cookie})
	w := &authTestLogoutResponse{ResponseRecorder: httptest.NewRecorder(), localLogout: make(chan struct{})}
	done := make(chan struct{})
	go func() { defer close(done); app.logout(w, r) }()
	released := false
	defer func() {
		if !released {
			close(release)
		}
		<-done
	}()
	// Logout sets its cookies after durable invalidation but before the SDK
	// waits for any active refresh and attempts remote revocation.
	select {
	case <-w.localLogout:
	case <-time.After(5 * time.Second):
		t.Fatal("local logout waited for the account service to finish refreshing")
	}
	if _, err := s.CurrentGrant(t.Context(), grant.DID); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("logout did not invalidate consent before waiting for refresh: %v", err)
	}
	close(release)
	released = true
	if err := <-refreshed; !errors.Is(err, ErrNoGrant) {
		t.Fatalf("in-flight refresh restored logout: %v", err)
	}
	<-done
	if w.Code != http.StatusSeeOther || revoked.Load() != 2 {
		t.Fatalf("remote revocation failure prevented local logout: status=%d calls=%d", w.Code, revoked.Load())
	}
}

func TestAuthSlowRevocationDoesNotBlockAnotherAccountsLogout(t *testing.T) {
	s, _ := authTestStore(t)
	first := authTestData(t)
	_, firstCookie, firstCSRF := authTestConsent(t, s, first)
	second := authTestData(t)
	second.AccountDID = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
	second.AccessToken, second.RefreshToken = "second-access", "second-refresh"
	secondGrant, secondCookie, secondCSRF := authTestConsent(t, s, second)
	pending := oauth.AuthRequestData{State: authTestToken(t)}
	ctx := context.WithValue(t.Context(), authBrowserKey, authTokenHash(authTestToken(t)))
	ctx = context.WithValue(ctx, authInitiatorKey, Viewer{DID: secondGrant.DID, SessionID: secondGrant.SessionID})
	if err := s.SaveAuthRequestInfo(ctx, pending); err != nil {
		t.Fatal(err)
	}
	app := authTestApp(t, s)
	revoking := make(chan struct{}, 1)
	release := make(chan struct{})
	defer close(release)
	app.oauth.Client.Transport = authTestTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != first.AuthServerRevocationEndpoint {
			t.Error("logout contacted an unexpected account endpoint")
			return nil, errors.New("unexpected account endpoint")
		}
		if err := r.ParseForm(); err != nil {
			return nil, err
		}
		if !strings.HasPrefix(r.PostForm.Get("token"), "second-") {
			select {
			case revoking <- struct{}{}:
			default:
			}
			<-release
		}
		return authTestResponse(""), nil
	})
	server := httptest.NewServer(testHandler(t, app))
	t.Cleanup(server.Close)
	client := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}
	type result struct {
		status int
		err    error
	}
	logout := func(cookie, csrf string) <-chan result {
		done := make(chan result, 1)
		go func() {
			r, err := http.NewRequest(http.MethodPost, server.URL+"/logout", strings.NewReader(url.Values{"csrf": {csrf}}.Encode()))
			if err != nil {
				done <- result{err: err}
				return
			}
			r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			r.AddCookie(&http.Cookie{Name: sessionCookieName, Value: cookie})
			response, err := client.Do(r)
			if err != nil {
				done <- result{err: err}
				return
			}
			closeErr := response.Body.Close()
			done <- result{status: response.StatusCode, err: closeErr}
		}()
		return done
	}
	logout(firstCookie, firstCSRF)
	select {
	case <-revoking:
	case <-time.After(5 * time.Second):
		t.Fatal("first logout did not reach revocation")
	}
	select {
	case result := <-logout(secondCookie, secondCSRF):
		if result.err != nil || result.status != http.StatusSeeOther {
			t.Fatalf("second logout failed: status=%d err=%v", result.status, result.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("another account's revocation blocked local logout")
	}
	if _, err := s.CurrentGrant(t.Context(), secondGrant.DID); !errors.Is(err, ErrNoGrant) {
		t.Fatalf("second account retained consent during unrelated revocation: %v", err)
	}
	var browsers, requests int
	if err := s.DB.QueryRow(`SELECT count(*) FROM oauth_browsers WHERE did=?`, secondGrant.DID).Scan(&browsers); err != nil {
		t.Fatal(err)
	}
	if err := s.DB.QueryRow(`SELECT count(*) FROM oauth_requests WHERE state=?`, pending.State).Scan(&requests); err != nil {
		t.Fatal(err)
	}
	if browsers != 0 || requests != 0 {
		t.Fatalf("second account retained browsers or pending logins: %d %d", browsers, requests)
	}
}

func TestAuthLoginCreatesMissingSpace(t *testing.T) {
	s, _ := authTestStore(t)
	sd := authTestData(t)
	_, _, _ = authTestConsent(t, s, sd)
	ctx := t.Context()
	if err := initWebStore(ctx, s); err != nil {
		t.Fatal(err)
	}
	if err := initProjection(ctx, s, "http://127.0.0.1:3002"); err != nil {
		t.Fatal(err)
	}
	app := authTestApp(t, s)
	expected := "at://" + sd.AccountDID.String() + "/space/com.example.privatefeed/self"
	var calls []string
	app.client = &http.Client{Transport: authTestTransport(func(r *http.Request) (*http.Response, error) {
		calls = append(calls, r.Method+" "+r.URL.Path)
		switch r.URL.Path {
		case "/xrpc/com.atproto.simplespace.createSpace":
			return authTestResponse(`{"uri":"` + expected + `"}`), nil
		case "/xrpc/com.atproto.simplespace.getSpace":
			return authTestResponse(`{"uri":"` + expected + `","readPolicy":{"$type":"` + memberListPolicy + `"},"writePolicy":{"$type":"` + memberListPolicy + `"},"appAccess":{"$type":"` + openAppPolicy + `"}}`), nil
		case "/xrpc/com.atproto.simplespace.listMembers":
			return authTestResponse(`{"members":[{"did":"` + sd.AccountDID.String() + `","read":true,"write":true}]}`), nil
		case "/xrpc/com.atproto.simplespace.putMember":
			return authTestResponse(`{}`), nil
		case "/xrpc/network.bsky.spacesync.notifySpaceAvailable":
			return authTestResponse(`{}`), nil
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			return authTestResponse(`{}`), nil
		}
	})}
	configureSyncTestServer(t, app)
	created, err := app.ensureOwnSpace(ctx, sd.AccountDID.String(), "alice.example")
	if err != nil || !created {
		t.Fatalf("missing space was not created: created=%v err=%v", created, err)
	}
	space, err := app.ownSpace(ctx, sd.AccountDID.String())
	if err != nil || space.Space != expected || space.Handle != "alice.example" {
		t.Fatalf("created space not saved: %+v %v", space, err)
	}
	created, err = app.ensureOwnSpace(ctx, sd.AccountDID.String(), "alice.example")
	if err != nil || created {
		t.Fatalf("existing space was created again: created=%v err=%v", created, err)
	}
	for _, call := range calls {
		if strings.HasSuffix(call, "/createSpace") && strings.Count(strings.Join(calls, "\n"), "/createSpace") != 1 {
			t.Fatalf("space creation was retried: %v", calls)
		}
	}
}

func TestAuthLoginDoesNotRecreateDeletedSpace(t *testing.T) {
	s, _ := authTestStore(t)
	sd := authTestData(t)
	ctx := t.Context()
	if err := initWebStore(ctx, s); err != nil {
		t.Fatal(err)
	}
	if err := initProjection(ctx, s, "http://127.0.0.1:3002"); err != nil {
		t.Fatal(err)
	}
	spaceRef := "at://" + sd.AccountDID.String() + "/space/com.example.privatefeed/self"
	if _, err := s.DB.ExecContext(ctx, `INSERT INTO sync_deleted_spaces(space) VALUES(?)`, spaceRef); err != nil {
		t.Fatal(err)
	}
	app := authTestApp(t, s)
	app.client = &http.Client{Transport: authTestTransport(func(r *http.Request) (*http.Response, error) {
		t.Errorf("deleted space reached the PDS: %s %s", r.Method, r.URL.Path)
		return authTestResponse(`{}`), nil
	})}
	created, err := app.ensureOwnSpace(ctx, sd.AccountDID.String(), "")
	if err != nil || created {
		t.Fatalf("deleted space was recreated: created=%v err=%v", created, err)
	}
}
